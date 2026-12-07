package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// OpType identifies the kind of mutation recorded in a WAL frame.
type OpType uint8

const (
	OpPut         OpType = 1
	OpDelete      OpType = 2
	OpDeleteRange OpType = 3
)

// Record represents a single logical KV mutation stored in the WAL.
type Record struct {
	Op       OpType
	Key      string
	Value    string // used by OpPut
	RangeEnd string // used by OpDeleteRange
}

var (
	ErrCRCMismatch   = errors.New("wal: crc mismatch")
	ErrClosed        = errors.New("wal: already closed")
	ErrInvalidRecord = errors.New("wal: invalid record")
)

const (
	// DefaultMaxSegmentSize is the default maximum size of a single WAL segment file (64 MiB).
	DefaultMaxSegmentSize int64 = 64 * 1024 * 1024

	frameHeaderSize  = 8 // [payloadLen: uint32][crc32: uint32]
	minPayloadSize   = 9 // [op: 1][keyLen: 4][argLen: 4]
	segmentNameWidth = 16
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Options configures WAL behavior.
type Options struct {
	MaxSegmentSize int64 // <= 0 uses DefaultMaxSegmentSize
	Sync           bool  // fsync after each Append
}

// WAL is an append-only write-ahead log segmented into sequentially numbered files.
type WAL struct {
	mu             sync.Mutex
	dir            string
	maxSegmentSize int64
	sync           bool

	curSeq  uint64
	curFile *os.File
	curSize int64
	closed  bool
}

type segmentFile struct {
	seq  uint64
	path string
}

// Open initializes or replays a WAL directory, returning the WAL handle and all valid records in order.
// If the last segment ends with a torn (incomplete) write, it is truncated back to the last valid frame.
func Open(dir string, opts Options) (*WAL, []Record, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, fmt.Errorf("wal: mkdir %q: %w", dir, err)
	}

	maxSeg := opts.MaxSegmentSize
	if maxSeg <= 0 {
		maxSeg = DefaultMaxSegmentSize
	}

	segs, err := listSegments(dir)
	if err != nil {
		return nil, nil, err
	}

	if len(segs) == 0 {
		seq := uint64(1)
		f, err := os.OpenFile(segmentPath(dir, seq), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return nil, nil, fmt.Errorf("wal: create initial segment: %w", err)
		}
		return &WAL{
			dir:            dir,
			maxSegmentSize: maxSeg,
			sync:           opts.Sync,
			curSeq:         seq,
			curFile:        f,
			curSize:        0,
		}, nil, nil
	}

	var records []Record
	var lastValidOff int64
	for i, seg := range segs {
		isLast := i == len(segs)-1
		recs, validOff, torn, err := replaySegment(seg.path)
		if err != nil {
			return nil, nil, err
		}
		records = append(records, recs...)
		lastValidOff = validOff

		if torn {
			if !isLast {
				return nil, nil, fmt.Errorf("%w: torn write in non-terminal segment %s", io.ErrUnexpectedEOF, seg.path)
			}
			if err := truncateSegment(seg.path, validOff); err != nil {
				return nil, nil, err
			}
		}
	}

	lastSeg := segs[len(segs)-1]
	f, err := os.OpenFile(lastSeg.path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("wal: open active segment %s: %w", lastSeg.path, err)
	}
	if _, err := f.Seek(lastValidOff, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("wal: seek active segment %s: %w", lastSeg.path, err)
	}

	return &WAL{
		dir:            dir,
		maxSegmentSize: maxSeg,
		sync:           opts.Sync,
		curSeq:         lastSeg.seq,
		curFile:        f,
		curSize:        lastValidOff,
	}, records, nil
}

// Append encodes and appends a single Record to the active WAL segment, rotating if needed.
func (w *WAL) Append(rec Record) error {
	frame, err := encodeFrame(rec)
	if err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrClosed
	}

	if w.curSize > 0 && w.curSize+int64(len(frame)) > w.maxSegmentSize {
		if err := w.rotateLocked(); err != nil {
			return err
		}
	}

	if err := writeFull(w.curFile, frame); err != nil {
		return fmt.Errorf("wal: write frame: %w", err)
	}
	w.curSize += int64(len(frame))

	if w.sync {
		if err := w.curFile.Sync(); err != nil {
			return fmt.Errorf("wal: sync: %w", err)
		}
	}
	return nil
}

// Close syncs and closes the active WAL segment. Calling Close more than once is a no-op.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true
	if w.curFile == nil {
		return nil
	}
	syncErr := w.curFile.Sync()
	closeErr := w.curFile.Close()
	w.curFile = nil
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func (w *WAL) rotateLocked() error {
	if w.curFile != nil {
		if err := w.curFile.Sync(); err != nil {
			return fmt.Errorf("wal: sync before rotate: %w", err)
		}
		if err := w.curFile.Close(); err != nil {
			return fmt.Errorf("wal: close before rotate: %w", err)
		}
		w.curFile = nil
	}

	nextSeq := w.curSeq + 1
	f, err := os.OpenFile(segmentPath(w.dir, nextSeq), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("wal: create rotated segment %d: %w", nextSeq, err)
	}
	w.curSeq = nextSeq
	w.curFile = f
	w.curSize = 0
	return nil
}

func segmentPath(dir string, seq uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%0*d.wal", segmentNameWidth, seq))
}

func listSegments(dir string) ([]segmentFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("wal: read dir %q: %w", dir, err)
	}

	var segs []segmentFile
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".wal") {
			continue
		}
		stem := strings.TrimSuffix(entry.Name(), ".wal")
		seq, err := strconv.ParseUint(stem, 10, 64)
		if err != nil || seq == 0 {
			continue
		}
		segs = append(segs, segmentFile{
			seq:  seq,
			path: filepath.Join(dir, entry.Name()),
		})
	}
	slices.SortFunc(segs, func(a, b segmentFile) int {
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return 0
	})
	return segs, nil
}

func replaySegment(path string) (records []Record, validOff int64, torn bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, false, fmt.Errorf("wal: open segment %s: %w", path, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, 0, false, fmt.Errorf("wal: stat segment %s: %w", path, err)
	}
	fileSize := info.Size()

	var hdr [frameHeaderSize]byte
	for {
		_, err := io.ReadFull(f, hdr[:])
		if errors.Is(err, io.EOF) {
			return records, validOff, false, nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return records, validOff, true, nil
		}
		if err != nil {
			return nil, 0, false, fmt.Errorf("wal: read header in %s: %w", path, err)
		}

		payloadLen := binary.LittleEndian.Uint32(hdr[0:4])
		expectedCRC := binary.LittleEndian.Uint32(hdr[4:8])
		remaining := fileSize - validOff - frameHeaderSize

		if int64(payloadLen) > remaining {
			return records, validOff, true, nil
		}
		if payloadLen < minPayloadSize {
			return nil, 0, false, fmt.Errorf("%w: payload length %d < %d", ErrInvalidRecord, payloadLen, minPayloadSize)
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(f, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return records, validOff, true, nil
			}
			return nil, 0, false, fmt.Errorf("wal: read payload in %s: %w", path, err)
		}

		if crc32.Checksum(payload, crcTable) != expectedCRC {
			return nil, 0, false, fmt.Errorf("%w: offset %d in %s", ErrCRCMismatch, validOff, path)
		}

		rec, err := decodePayload(payload)
		if err != nil {
			return nil, 0, false, err
		}
		records = append(records, rec)
		validOff += frameHeaderSize + int64(payloadLen)
	}
}

func truncateSegment(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("wal: open for truncate %s: %w", path, err)
	}
	defer f.Close()

	if err := f.Truncate(size); err != nil {
		return fmt.Errorf("wal: truncate %s to %d: %w", path, size, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("wal: sync after truncate %s: %w", path, err)
	}
	return nil
}

func encodeFrame(rec Record) ([]byte, error) {
	var arg string
	switch rec.Op {
	case OpPut:
		arg = rec.Value
	case OpDelete:
		arg = ""
	case OpDeleteRange:
		arg = rec.RangeEnd
	default:
		return nil, fmt.Errorf("%w: unknown op %d", ErrInvalidRecord, rec.Op)
	}

	payloadLen := minPayloadSize + len(rec.Key) + len(arg)
	frame := make([]byte, frameHeaderSize+payloadLen)
	payload := frame[frameHeaderSize:]

	payload[0] = byte(rec.Op)
	binary.LittleEndian.PutUint32(payload[1:5], uint32(len(rec.Key)))
	copy(payload[5:5+len(rec.Key)], rec.Key)

	argOff := 5 + len(rec.Key)
	binary.LittleEndian.PutUint32(payload[argOff:argOff+4], uint32(len(arg)))
	copy(payload[argOff+4:], arg)

	crc := crc32.Checksum(payload, crcTable)
	binary.LittleEndian.PutUint32(frame[0:4], uint32(payloadLen))
	binary.LittleEndian.PutUint32(frame[4:8], crc)
	return frame, nil
}

func decodePayload(payload []byte) (Record, error) {
	if len(payload) < minPayloadSize {
		return Record{}, ErrInvalidRecord
	}

	op := OpType(payload[0])
	keyLen := int(binary.LittleEndian.Uint32(payload[1:5]))
	if 5+keyLen+4 > len(payload) {
		return Record{}, ErrInvalidRecord
	}
	key := string(payload[5 : 5+keyLen])

	argOff := 5 + keyLen
	argLen := int(binary.LittleEndian.Uint32(payload[argOff : argOff+4]))
	if argOff+4+argLen != len(payload) {
		return Record{}, ErrInvalidRecord
	}
	arg := string(payload[argOff+4:])

	rec := Record{Op: op, Key: key}
	switch op {
	case OpPut:
		rec.Value = arg
	case OpDelete:
		if argLen != 0 {
			return Record{}, ErrInvalidRecord
		}
	case OpDeleteRange:
		rec.RangeEnd = arg
	default:
		return Record{}, fmt.Errorf("%w: unknown op %d", ErrInvalidRecord, op)
	}
	return rec, nil
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		data = data[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
