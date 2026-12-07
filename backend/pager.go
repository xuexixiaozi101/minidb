package backend

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
)

const (
	// PageSize is the fixed 4 KiB disk page size used by the B+ tree pager.
	PageSize = 4096

	nodeHeaderSize      = 24
	nodeTypeInternal    = 1
	nodeTypeLeaf        = 2
	maxInlineValueBytes = 1024
	overflowHeaderSize  = 8
	overflowChunkSize   = PageSize - overflowHeaderSize

	freelistHeaderSize = 16 // [nextPageID:8][count:4][pad:4]
	freelistMaxPerPage = (PageSize - freelistHeaderSize) / 8

	metaMagic   = "MDB+"
	metaVersion = 2
	metaCRCSize = 72
	minPages    = 2 // Page 0 and Page 1 are alternating dual Meta Pages
)

var (
	ErrCorruptMeta  = errors.New("backend: corrupt meta page")
	ErrCorruptPage  = errors.New("backend: corrupt b+tree page")
	ErrClosed       = errors.New("backend: closed")
	backendCRCTable = crc32.MakeTable(crc32.Castagnoli)
)

// RevKey is a 16-byte fixed-size B+ tree key representing an MVCC revision (Main, Sub).
type RevKey struct {
	Main uint64
	Sub  uint64
}

// Compare orders RevKeys lexicographically by (Main, Sub).
func (k RevKey) Compare(other RevKey) int {
	if k.Main < other.Main {
		return -1
	}
	if k.Main > other.Main {
		return 1
	}
	if k.Sub < other.Sub {
		return -1
	}
	if k.Sub > other.Sub {
		return 1
	}
	return 0
}

// IsZero reports whether both Main and Sub are zero.
func (k RevKey) IsZero() bool {
	return k.Main == 0 && k.Sub == 0
}

// Encode writes the 16-byte big-endian representation of k into dst.
func (k RevKey) Encode(dst []byte) {
	binary.BigEndian.PutUint64(dst[0:8], k.Main)
	binary.BigEndian.PutUint64(dst[8:16], k.Sub)
}

// DecodeRevKey decodes a 16-byte big-endian RevKey from src.
func DecodeRevKey(src []byte) RevKey {
	return RevKey{
		Main: binary.BigEndian.Uint64(src[0:8]),
		Sub:  binary.BigEndian.Uint64(src[8:16]),
	}
}

type metaPage struct {
	TxID            uint64
	RootPageID      uint64
	PageCount       uint64
	EntryCount      uint64
	ConsistentIndex uint64
	CompactRev      int64
	FreelistPageID  uint64
	FreelistLen     uint32
}

func encodeMeta(m metaPage) []byte {
	buf := make([]byte, PageSize)
	copy(buf[0:4], metaMagic)
	binary.LittleEndian.PutUint32(buf[4:8], metaVersion)
	binary.LittleEndian.PutUint32(buf[8:12], PageSize)
	binary.LittleEndian.PutUint64(buf[12:20], m.TxID)
	binary.LittleEndian.PutUint64(buf[20:28], m.RootPageID)
	binary.LittleEndian.PutUint64(buf[28:36], m.PageCount)
	binary.LittleEndian.PutUint64(buf[36:44], m.EntryCount)
	binary.LittleEndian.PutUint64(buf[44:52], m.ConsistentIndex)
	binary.LittleEndian.PutUint64(buf[52:60], uint64(m.CompactRev))
	binary.LittleEndian.PutUint64(buf[60:68], m.FreelistPageID)
	binary.LittleEndian.PutUint32(buf[68:72], m.FreelistLen)
	crc := crc32.Checksum(buf[0:metaCRCSize], backendCRCTable)
	binary.LittleEndian.PutUint32(buf[72:76], crc)
	return buf
}

func decodeMeta(buf []byte) (metaPage, error) {
	if len(buf) < PageSize {
		return metaPage{}, ErrCorruptMeta
	}
	if string(buf[0:4]) != metaMagic {
		return metaPage{}, fmt.Errorf("%w: bad magic %q", ErrCorruptMeta, string(buf[0:4]))
	}
	if ver := binary.LittleEndian.Uint32(buf[4:8]); ver != metaVersion {
		return metaPage{}, fmt.Errorf("%w: unsupported version %d", ErrCorruptMeta, ver)
	}
	if ps := binary.LittleEndian.Uint32(buf[8:12]); ps != PageSize {
		return metaPage{}, fmt.Errorf("%w: unsupported page size %d", ErrCorruptMeta, ps)
	}
	wantCRC := binary.LittleEndian.Uint32(buf[72:76])
	if gotCRC := crc32.Checksum(buf[0:metaCRCSize], backendCRCTable); gotCRC != wantCRC {
		return metaPage{}, fmt.Errorf("%w: crc mismatch", ErrCorruptMeta)
	}
	m := metaPage{
		TxID:            binary.LittleEndian.Uint64(buf[12:20]),
		RootPageID:      binary.LittleEndian.Uint64(buf[20:28]),
		PageCount:       binary.LittleEndian.Uint64(buf[28:36]),
		EntryCount:      binary.LittleEndian.Uint64(buf[36:44]),
		ConsistentIndex: binary.LittleEndian.Uint64(buf[44:52]),
		CompactRev:      int64(binary.LittleEndian.Uint64(buf[52:60])),
		FreelistPageID:  binary.LittleEndian.Uint64(buf[60:68]),
		FreelistLen:     binary.LittleEndian.Uint32(buf[68:72]),
	}
	if m.PageCount < minPages {
		return metaPage{}, fmt.Errorf("%w: page count %d < %d", ErrCorruptMeta, m.PageCount, minPages)
	}
	return m, nil
}

// pager manages fixed 4 KiB pages with dual Meta Pages (Page 0 & 1), CoW dirty buffering,
// an LRU page cache, and a persistent Freelist for page recycling.
type pager struct {
	file     *os.File
	memPages [][]byte
	meta     metaPage
	sync     bool
	closed   bool

	cache         *pageCache
	dirtyPages    map[uint64][]byte
	inCurrentTx   map[uint64]struct{}
	freePool      []uint64 // freed in prior committed transactions; safe to allocate now
	pendingFree   []uint64 // freed in current uncommitted transaction; safe to reuse after commit
	freelistPages []uint64 // page IDs holding the currently committed freelist chain
	dirty         bool
}

func openPager(path string, syncWrite bool, cacheSize int) (*pager, error) {
	p := &pager{
		sync:        syncWrite,
		cache:       newPageCache(cacheSize),
		dirtyPages:  make(map[uint64][]byte),
		inCurrentTx: make(map[uint64]struct{}),
	}

	if path == "" {
		p.memPages = [][]byte{make([]byte, PageSize), make([]byte, PageSize)}
		p.meta = metaPage{TxID: 1, PageCount: minPages}
		if err := p.writeRawPage(0, encodeMeta(p.meta)); err != nil {
			return nil, err
		}
		if err := p.writeRawPage(1, encodeMeta(p.meta)); err != nil {
			return nil, err
		}
		return p, nil
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("backend: mkdir %q: %w", filepath.Dir(path), err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("backend: open %q: %w", path, err)
	}
	p.file = f

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("backend: stat %q: %w", path, err)
	}

	if info.Size() == 0 {
		p.meta = metaPage{TxID: 1, PageCount: minPages}
		enc := encodeMeta(p.meta)
		if err := p.writeRawPage(0, enc); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := p.writeRawPage(1, enc); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := p.syncFile(); err != nil {
			_ = f.Close()
			return nil, err
		}
		return p, nil
	}

	// Dual Meta Page recovery: pick the valid Meta Page with the higher TxID.
	buf0, err0 := p.readRawPage(0)
	buf1, err1 := p.readRawPage(1)

	var m0, m1 metaPage
	var ok0, ok1 bool
	if err0 == nil {
		if dec, err := decodeMeta(buf0); err == nil {
			m0, ok0 = dec, true
		}
	}
	if err1 == nil {
		if dec, err := decodeMeta(buf1); err == nil {
			m1, ok1 = dec, true
		}
	}

	switch {
	case ok0 && ok1:
		if m1.TxID >= m0.TxID {
			p.meta = m1
		} else {
			p.meta = m0
		}
	case ok0:
		p.meta = m0
	case ok1:
		p.meta = m1
	default:
		_ = f.Close()
		return nil, ErrCorruptMeta
	}

	if err := p.loadFreelist(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return p, nil
}

func (p *pager) loadFreelist() error {
	if p.meta.FreelistPageID == 0 || p.meta.FreelistLen == 0 {
		return nil
	}
	remaining := int(p.meta.FreelistLen)
	cur := p.meta.FreelistPageID
	for cur != 0 && remaining > 0 {
		p.freelistPages = append(p.freelistPages, cur)
		buf, err := p.readRawPage(cur)
		if err != nil {
			return fmt.Errorf("backend: read freelist page %d: %w", cur, err)
		}
		nextID := binary.LittleEndian.Uint64(buf[0:8])
		cnt := int(binary.LittleEndian.Uint32(buf[8:12]))
		if cnt > freelistMaxPerPage || cnt > remaining {
			return fmt.Errorf("%w: invalid freelist count %d", ErrCorruptPage, cnt)
		}
		for i := range cnt {
			off := freelistHeaderSize + i*8
			id := binary.LittleEndian.Uint64(buf[off : off+8])
			p.freePool = append(p.freePool, id)
		}
		remaining -= cnt
		cur = nextID
	}
	return nil
}

func (p *pager) readRawPage(id uint64) ([]byte, error) {
	if p.closed {
		return nil, ErrClosed
	}
	buf := make([]byte, PageSize)
	if p.file == nil {
		if id >= uint64(len(p.memPages)) {
			return nil, fmt.Errorf("%w: page %d out of bounds", ErrCorruptPage, id)
		}
		copy(buf, p.memPages[id])
		return buf, nil
	}
	if _, err := p.file.ReadAt(buf, int64(id)*PageSize); err != nil {
		return nil, fmt.Errorf("backend: read page %d: %w", id, err)
	}
	return buf, nil
}

func (p *pager) writeRawPage(id uint64, buf []byte) error {
	if p.closed {
		return ErrClosed
	}
	if len(buf) != PageSize {
		return fmt.Errorf("backend: invalid page buffer len %d", len(buf))
	}
	if p.file == nil {
		for uint64(len(p.memPages)) <= id {
			p.memPages = append(p.memPages, make([]byte, PageSize))
		}
		copy(p.memPages[id], buf)
		return nil
	}
	if _, err := p.file.WriteAt(buf, int64(id)*PageSize); err != nil {
		return fmt.Errorf("backend: write page %d: %w", id, err)
	}
	return nil
}

func (p *pager) readPage(id uint64) ([]byte, error) {
	if p.closed {
		return nil, ErrClosed
	}
	if id >= p.meta.PageCount {
		return nil, fmt.Errorf("%w: page %d out of bounds (count=%d)", ErrCorruptPage, id, p.meta.PageCount)
	}
	if dirty, ok := p.dirtyPages[id]; ok {
		return slices.Clone(dirty), nil
	}
	if cached, ok := p.cache.Get(id); ok {
		return cached, nil
	}
	buf, err := p.readRawPage(id)
	if err != nil {
		return nil, err
	}
	p.cache.Put(id, buf)
	return buf, nil
}

// allocPage returns a recycled page from freePool (freed in prior committed transactions)
// or extends the file by one page. The returned page is marked as owned by the current tx.
func (p *pager) allocPage() uint64 {
	var id uint64
	if n := len(p.freePool); n > 0 {
		id = p.freePool[n-1]
		p.freePool = p.freePool[:n-1]
	} else {
		id = p.meta.PageCount
		p.meta.PageCount++
	}
	p.inCurrentTx[id] = struct{}{}
	p.dirty = true
	return id
}

// stagePage buffers a page write in dirtyPages. Never modifies committed pages on disk before commit.
func (p *pager) stagePage(id uint64, buf []byte) {
	p.dirtyPages[id] = slices.Clone(buf)
	p.dirty = true
}

// cowPageID returns id directly if it was already allocated in the current uncommitted tx,
// otherwise allocates a fresh page and marks the old committed page id for freeing after commit.
func (p *pager) cowPageID(oldID uint64) uint64 {
	if _, ok := p.inCurrentTx[oldID]; ok {
		return oldID
	}
	p.freePage(oldID)
	return p.allocPage()
}

// freePage schedules a page for recycling. Pages from the current tx can return to freePool
// immediately; pages from prior committed snapshots wait in pendingFree until commit finishes.
func (p *pager) freePage(id uint64) {
	if id < minPages {
		return
	}
	p.cache.Delete(id)
	delete(p.dirtyPages, id)
	if _, ok := p.inCurrentTx[id]; ok {
		delete(p.inCurrentTx, id)
		p.freePool = append(p.freePool, id)
		return
	}
	p.pendingFree = append(p.pendingFree, id)
	p.dirty = true
}

// commit atomically flushes all dirty pages, persists the updated Freelist, syncs data pages,
// and flips the alternating Meta Page (TxID % 2).
func (p *pager) commit() error {
	if p.closed {
		return ErrClosed
	}
	if !p.dirty {
		return nil
	}

	// Old freelist pages belonged to the previous committed snapshot; free them for next tx.
	for _, flID := range p.freelistPages {
		p.pendingFree = append(p.pendingFree, flID)
	}
	p.freelistPages = nil

	// Persist the updated freelist (freePool + pendingFree) into newly allocated pages.
	totalFree := len(p.freePool) + len(p.pendingFree)
	if totalFree == 0 {
		p.meta.FreelistPageID = 0
		p.meta.FreelistLen = 0
	} else {
		numPages := (totalFree + freelistMaxPerPage - 1) / freelistMaxPerPage
		newFLPages := make([]uint64, numPages)
		for i := range numPages {
			newFLPages[i] = p.allocPage()
		}

		// Recompute combined free list after allocPage may have popped from freePool.
		allFree := make([]uint64, 0, len(p.freePool)+len(p.pendingFree))
		allFree = append(allFree, p.freePool...)
		allFree = append(allFree, p.pendingFree...)

		if len(allFree) == 0 {
			// Rare case: allocating the freelist pages drained freePool and pendingFree was empty.
			for _, id := range newFLPages {
				delete(p.inCurrentTx, id)
				p.freePool = append(p.freePool, id)
			}
			p.meta.FreelistPageID = 0
			p.meta.FreelistLen = 0
		} else {
			usedPages := (len(allFree) + freelistMaxPerPage - 1) / freelistMaxPerPage
			for _, unused := range newFLPages[usedPages:] {
				delete(p.inCurrentTx, unused)
				p.freePool = append(p.freePool, unused)
			}
			newFLPages = newFLPages[:usedPages]

			for i, pageID := range newFLPages {
				buf := make([]byte, PageSize)
				var nextID uint64
				if i+1 < len(newFLPages) {
					nextID = newFLPages[i+1]
				}
				start := i * freelistMaxPerPage
				end := min(start+freelistMaxPerPage, len(allFree))
				cnt := end - start

				binary.LittleEndian.PutUint64(buf[0:8], nextID)
				binary.LittleEndian.PutUint32(buf[8:12], uint32(cnt))
				for j := range cnt {
					off := freelistHeaderSize + j*8
					binary.LittleEndian.PutUint64(buf[off:off+8], allFree[start+j])
				}
				p.stagePage(pageID, buf)
			}
			p.meta.FreelistPageID = newFLPages[0]
			p.meta.FreelistLen = uint32(len(allFree))
			p.freelistPages = newFLPages
		}
	}

	// Step 1: Flush all dirty data/freelist pages to disk and refresh LRU cache.
	pageIDs := make([]uint64, 0, len(p.dirtyPages))
	for id := range p.dirtyPages {
		pageIDs = append(pageIDs, id)
	}
	slices.Sort(pageIDs)
	for _, id := range pageIDs {
		buf := p.dirtyPages[id]
		if err := p.writeRawPage(id, buf); err != nil {
			return err
		}
		p.cache.Put(id, buf)
	}

	// Step 2: Sync data pages BEFORE flipping the Meta Page so meta never points to unwritten pages.
	if p.sync {
		if err := p.syncFile(); err != nil {
			return err
		}
	}

	// Step 3: Atomically advance TxID and write the alternating Meta Page (Page 0 or Page 1).
	p.meta.TxID++
	metaSlot := p.meta.TxID % 2
	if err := p.writeRawPage(metaSlot, encodeMeta(p.meta)); err != nil {
		return err
	}
	if p.sync {
		if err := p.syncFile(); err != nil {
			return err
		}
	}

	// Step 4: Now that the new Meta Page is durable, pendingFree pages are safe to reuse in future txs.
	p.freePool = append(p.freePool, p.pendingFree...)
	p.pendingFree = p.pendingFree[:0]
	clear(p.dirtyPages)
	clear(p.inCurrentTx)
	p.dirty = false
	return nil
}

// rollback discards uncommitted CoW mutations (used when an Update callback returns an error).
type pagerSnapshot struct {
	meta        metaPage
	freePoolLen int
	dirtyPages  map[uint64][]byte
	inCurrentTx map[uint64]struct{}
	pendingFree []uint64
	dirty       bool
}

func (p *pager) snapshotState() pagerSnapshot {
	dp := make(map[uint64][]byte, len(p.dirtyPages))
	for k, v := range p.dirtyPages {
		dp[k] = slices.Clone(v)
	}
	ict := make(map[uint64]struct{}, len(p.inCurrentTx))
	for k := range p.inCurrentTx {
		ict[k] = struct{}{}
	}
	return pagerSnapshot{
		meta:        p.meta,
		freePoolLen: len(p.freePool),
		dirtyPages:  dp,
		inCurrentTx: ict,
		pendingFree: slices.Clone(p.pendingFree),
		dirty:       p.dirty,
	}
}

func (p *pager) restoreState(s pagerSnapshot) {
	p.meta = s.meta
	p.dirtyPages = s.dirtyPages
	p.inCurrentTx = s.inCurrentTx
	p.pendingFree = s.pendingFree
	p.dirty = s.dirty
	if len(p.freePool) > s.freePoolLen {
		p.freePool = p.freePool[:s.freePoolLen]
	}
}

func (p *pager) syncFile() error {
	if p.closed || p.file == nil {
		return nil
	}
	return p.file.Sync()
}

func (p *pager) writeOverflow(data []byte) uint64 {
	numPages := (len(data) + overflowChunkSize - 1) / overflowChunkSize
	if numPages == 0 {
		numPages = 1
	}
	pageIDs := make([]uint64, numPages)
	for i := range numPages {
		pageIDs[i] = p.allocPage()
	}

	for i, id := range pageIDs {
		buf := make([]byte, PageSize)
		var nextID uint64
		if i+1 < len(pageIDs) {
			nextID = pageIDs[i+1]
		}
		binary.LittleEndian.PutUint64(buf[0:8], nextID)

		start := i * overflowChunkSize
		end := min(start+overflowChunkSize, len(data))
		copy(buf[8:], data[start:end])

		p.stagePage(id, buf)
	}
	return pageIDs[0]
}

func (p *pager) readOverflow(firstPageID uint64, totalLen int) ([]byte, error) {
	out := make([]byte, 0, totalLen)
	cur := firstPageID
	for len(out) < totalLen {
		if cur == 0 {
			return nil, fmt.Errorf("%w: truncated overflow chain", ErrCorruptPage)
		}
		buf, err := p.readPage(cur)
		if err != nil {
			return nil, err
		}
		nextID := binary.LittleEndian.Uint64(buf[0:8])
		need := min(totalLen-len(out), overflowChunkSize)
		out = append(out, buf[8:8+need]...)
		cur = nextID
	}
	return out, nil
}

func (p *pager) freeOverflowChain(firstPageID uint64) error {
	cur := firstPageID
	for cur != 0 {
		buf, err := p.readPage(cur)
		if err != nil {
			return err
		}
		nextID := binary.LittleEndian.Uint64(buf[0:8])
		p.freePage(cur)
		cur = nextID
	}
	return nil
}

func (p *pager) close() error {
	if p.closed {
		return nil
	}
	commitErr := p.commit()
	p.closed = true
	if p.file == nil {
		return commitErr
	}
	syncErr := p.file.Sync()
	closeErr := p.file.Close()
	p.file = nil
	if commitErr != nil {
		return commitErr
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
