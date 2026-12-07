package wal

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestWALAppendAndReplay(t *testing.T) {
	dir := t.TempDir()
	w, recs, err := Open(dir, Options{Sync: true})
	if err != nil {
		t.Fatalf("Open empty dir failed: %v", err)
	}
	if len(recs) != 0 {
		t.Fatalf("expected 0 initial records, got %d", len(recs))
	}

	want := []Record{
		{Op: OpPut, Key: "k1", Value: "v1"},
		{Op: OpPut, Key: "empty", Value: ""},
		{Op: OpDelete, Key: "k1"},
		{Op: OpDeleteRange, Key: "app/", RangeEnd: "\x00"},
	}
	for _, r := range want {
		if err := w.Append(r); err != nil {
			t.Fatalf("Append(%+v) failed: %v", r, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	w2, got, err := Open(dir, Options{Sync: true})
	if err != nil {
		t.Fatalf("Reopen failed: %v", err)
	}
	defer w2.Close()

	if !slices.Equal(got, want) {
		t.Fatalf("replayed records = %+v, want %+v", got, want)
	}
}

func TestWALSegmentRotation(t *testing.T) {
	dir := t.TempDir()
	w, _, err := Open(dir, Options{MaxSegmentSize: 64, Sync: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	var want []Record
	for i := range 10 {
		r := Record{Op: OpPut, Key: "key-" + string(rune('a'+i)), Value: "value-payload"}
		if err := w.Append(r); err != nil {
			t.Fatalf("Append %d failed: %v", i, err)
		}
		want = append(want, r)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	files, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	if err != nil {
		t.Fatalf("Glob failed: %v", err)
	}
	if len(files) < 2 {
		t.Fatalf("expected segment rotation to produce >=2 wal files, got %d (%v)", len(files), files)
	}

	w2, got, err := Open(dir, Options{MaxSegmentSize: 64, Sync: true})
	if err != nil {
		t.Fatalf("Reopen failed: %v", err)
	}
	defer w2.Close()

	if !slices.Equal(got, want) {
		t.Fatalf("replayed %d records, want %d", len(got), len(want))
	}

	extra := Record{Op: OpPut, Key: "after-rotate", Value: "ok"}
	if err := w2.Append(extra); err != nil {
		t.Fatalf("Append after reopen failed: %v", err)
	}
}

func TestWALCRCMismatch(t *testing.T) {
	dir := t.TempDir()
	w, _, err := Open(dir, Options{Sync: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if err := w.Append(Record{Op: OpPut, Key: "alpha", Value: "beta"}); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	segPath := filepath.Join(dir, "0000000000000001.wal")
	data, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	// Flip a byte inside the payload (past the 8-byte frame header).
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(segPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCRCMismatch) {
		t.Fatalf("Open corrupted WAL err = %v, want ErrCRCMismatch", err)
	}
}

func TestWALTornWriteRecovery(t *testing.T) {
	dir := t.TempDir()
	w, _, err := Open(dir, Options{Sync: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	r1 := Record{Op: OpPut, Key: "k1", Value: "v1"}
	r2 := Record{Op: OpPut, Key: "k2", Value: "v2"}
	if err := w.Append(r1); err != nil {
		t.Fatalf("Append r1 failed: %v", err)
	}
	if err := w.Append(r2); err != nil {
		t.Fatalf("Append r2 failed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Simulate an incomplete/torn write at the tail of the last segment.
	segPath := filepath.Join(dir, "0000000000000001.wal")
	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("OpenFile failed: %v", err)
	}
	if _, err := f.Write([]byte{0x20, 0x00, 0x00, 0x00, 0xaa}); err != nil {
		_ = f.Close()
		t.Fatalf("Write torn tail failed: %v", err)
	}
	_ = f.Close()

	w2, got, err := Open(dir, Options{Sync: true})
	if err != nil {
		t.Fatalf("Open with torn tail failed: %v", err)
	}
	if !slices.Equal(got, []Record{r1, r2}) {
		_ = w2.Close()
		t.Fatalf("recovered records = %+v, want [%+v %+v]", got, r1, r2)
	}

	r3 := Record{Op: OpPut, Key: "k3", Value: "v3"}
	if err := w2.Append(r3); err != nil {
		_ = w2.Close()
		t.Fatalf("Append r3 after torn recovery failed: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("Close w2 failed: %v", err)
	}

	w3, got3, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Reopen after r3 failed: %v", err)
	}
	defer w3.Close()
	if !slices.Equal(got3, []Record{r1, r2, r3}) {
		t.Fatalf("replayed records after r3 = %+v, want 3 records", got3)
	}
}

func TestWALAppendAfterClose(t *testing.T) {
	w, _, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// Second Close is idempotent.
	if err := w.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	if err := w.Append(Record{Op: OpPut, Key: "k", Value: "v"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close err = %v, want ErrClosed", err)
	}
}
