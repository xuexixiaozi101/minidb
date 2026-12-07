package raftnode

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"mini-db/raft"
)

const (
	raftWALFileName = "raft.wal"
	frameHeaderSize = 8 // [payloadLen: uint32][crc32: uint32]

	recTypeHardState byte = 1
	recTypeEntry     byte = 2
)

var (
	errWALCRCMismatch = errors.New("raftnode: wal crc mismatch")
	crcTable          = crc32.MakeTable(crc32.Castagnoli)
)

// raftWAL persists Raft HardState and Entry records in a single CRC32-framed WAL file.
type raftWAL struct {
	mu   sync.Mutex
	file *os.File
	sync bool
}

func openRaftWAL(dir string, syncWrite bool) (*raftWAL, *raft.HardState, []raft.Entry, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, nil, fmt.Errorf("raftnode: mkdir %q: %w", dir, err)
	}

	path := filepath.Join(dir, raftWALFileName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("raftnode: open %s: %w", path, err)
	}

	hs, entries, validOff, torn, err := replayRaftWAL(f)
	if err != nil {
		_ = f.Close()
		return nil, nil, nil, err
	}

	if torn {
		if err := f.Truncate(validOff); err != nil {
			_ = f.Close()
			return nil, nil, nil, fmt.Errorf("raftnode: truncate torn tail in %s: %w", path, err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, nil, nil, fmt.Errorf("raftnode: sync after truncate %s: %w", path, err)
		}
	}

	if _, err := f.Seek(validOff, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, nil, nil, fmt.Errorf("raftnode: seek %s: %w", path, err)
	}

	return &raftWAL{
		file: f,
		sync: syncWrite,
	}, hs, entries, nil
}

func replayRaftWAL(f *os.File) (hs *raft.HardState, entries []raft.Entry, validOff int64, torn bool, err error) {
	info, err := f.Stat()
	if err != nil {
		return nil, nil, 0, false, fmt.Errorf("raftnode: stat wal: %w", err)
	}
	fileSize := info.Size()

	var hdr [frameHeaderSize]byte
	for {
		_, err := io.ReadFull(f, hdr[:])
		if errors.Is(err, io.EOF) {
			return hs, entries, validOff, false, nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return hs, entries, validOff, true, nil
		}
		if err != nil {
			return nil, nil, 0, false, fmt.Errorf("raftnode: read wal header: %w", err)
		}

		payloadLen := binary.LittleEndian.Uint32(hdr[0:4])
		expectedCRC := binary.LittleEndian.Uint32(hdr[4:8])
		remaining := fileSize - validOff - frameHeaderSize

		if int64(payloadLen) > remaining {
			return hs, entries, validOff, true, nil
		}
		if payloadLen < 1 {
			return nil, nil, 0, false, errors.New("raftnode: wal frame payload too small")
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(f, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return hs, entries, validOff, true, nil
			}
			return nil, nil, 0, false, fmt.Errorf("raftnode: read wal payload: %w", err)
		}

		if crc32.Checksum(payload, crcTable) != expectedCRC {
			return nil, nil, 0, false, fmt.Errorf("%w at offset %d", errWALCRCMismatch, validOff)
		}

		switch payload[0] {
		case recTypeHardState:
			var st raft.HardState
			if err := json.Unmarshal(payload[1:], &st); err != nil {
				return nil, nil, 0, false, fmt.Errorf("raftnode: unmarshal HardState: %w", err)
			}
			hs = &st
		case recTypeEntry:
			var ent raft.Entry
			if err := json.Unmarshal(payload[1:], &ent); err != nil {
				return nil, nil, 0, false, fmt.Errorf("raftnode: unmarshal Entry: %w", err)
			}
			entries = append(entries, ent)
		default:
			return nil, nil, 0, false, fmt.Errorf("raftnode: unknown wal record type %d", payload[0])
		}

		validOff += frameHeaderSize + int64(payloadLen)
	}
}

func (w *raftWAL) Save(hs *raft.HardState, entries []raft.Entry) error {
	hasHS := !raft.IsEmptyHardState(hs)
	if !hasHS && len(entries) == 0 {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return ErrStopped
	}

	for _, ent := range entries {
		data, err := json.Marshal(ent)
		if err != nil {
			return fmt.Errorf("raftnode: marshal Entry: %w", err)
		}
		if err := w.writeFrameLocked(recTypeEntry, data); err != nil {
			return err
		}
	}

	if hasHS {
		data, err := json.Marshal(hs)
		if err != nil {
			return fmt.Errorf("raftnode: marshal HardState: %w", err)
		}
		if err := w.writeFrameLocked(recTypeHardState, data); err != nil {
			return err
		}
	}

	if w.sync {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("raftnode: sync wal: %w", err)
		}
	}
	return nil
}

func (w *raftWAL) writeFrameLocked(recType byte, body []byte) error {
	payloadLen := 1 + len(body)
	frame := make([]byte, frameHeaderSize+payloadLen)
	payload := frame[frameHeaderSize:]
	payload[0] = recType
	copy(payload[1:], body)

	crc := crc32.Checksum(payload, crcTable)
	binary.LittleEndian.PutUint32(frame[0:4], uint32(payloadLen))
	binary.LittleEndian.PutUint32(frame[4:8], crc)

	for len(frame) > 0 {
		n, err := w.file.Write(frame)
		frame = frame[n:]
		if err != nil {
			return fmt.Errorf("raftnode: write wal frame: %w", err)
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func (w *raftWAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return nil
	}
	syncErr := w.file.Sync()
	closeErr := w.file.Close()
	w.file = nil
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
