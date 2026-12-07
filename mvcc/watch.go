package mvcc

import (
	"sync"

	"mini-db/backend"
)

// WatchEventBatch carries one revision's matching events (or a compaction/cancel notification)
// to a single Watcher subscriber.
type WatchEventBatch struct {
	WatchID         int64
	Revision        int64
	CompactRevision int64
	Canceled        bool
	CancelReason    string
	Events          []Event
}

// Watcher receives ordered MVCC event batches for a watched key or range.
type Watcher struct {
	store    *Store
	id       int64
	key      string
	rangeEnd string
	prevKV   bool

	ch            chan WatchEventBatch
	qmu           sync.Mutex
	queue         []WatchEventBatch
	drainAndClose bool
	closed        bool

	notify     chan struct{}
	done       chan struct{}
	cancelOnce sync.Once
}

func newWatcher(s *Store, id int64, key, rangeEnd string, prevKV bool) *Watcher {
	w := &Watcher{
		store:    s,
		id:       id,
		key:      key,
		rangeEnd: rangeEnd,
		prevKV:   prevKV,
		ch:       make(chan WatchEventBatch, 16),
		notify:   make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
	go w.deliverLoop()
	return w
}

// ID returns the unique watcher identifier assigned by the Store.
func (w *Watcher) ID() int64 {
	return w.id
}

// Chan returns the read-only channel delivering WatchEventBatches. It closes when the watcher is canceled.
func (w *Watcher) Chan() <-chan WatchEventBatch {
	return w.ch
}

// Cancel unregisters the watcher from the Store and stops event delivery. Safe to call multiple times.
func (w *Watcher) Cancel() {
	if w.store != nil {
		w.store.removeWatcher(w.id)
	}
	w.closeInternal()
}

func (w *Watcher) closeInternal() {
	w.cancelOnce.Do(func() {
		w.qmu.Lock()
		w.closed = true
		w.queue = nil
		w.qmu.Unlock()
		close(w.done)
	})
}

func (w *Watcher) enqueue(batch WatchEventBatch, closeAfter bool) {
	w.qmu.Lock()
	if w.closed {
		w.qmu.Unlock()
		return
	}
	w.queue = append(w.queue, batch)
	if closeAfter {
		w.drainAndClose = true
	}
	w.qmu.Unlock()

	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func (w *Watcher) deliverLoop() {
	defer close(w.ch)
	for {
		for {
			w.qmu.Lock()
			if w.closed {
				w.qmu.Unlock()
				return
			}
			if len(w.queue) == 0 {
				shouldClose := w.drainAndClose
				w.qmu.Unlock()
				if shouldClose {
					return
				}
				break
			}
			batch := w.queue[0]
			w.queue = w.queue[1:]
			w.qmu.Unlock()

			select {
			case w.ch <- batch:
			case <-w.done:
				return
			}
		}

		select {
		case <-w.notify:
		case <-w.done:
			return
		}
	}
}

// Watch registers a watcher on [key, rangeEnd) starting at startRev (inclusive when > 0, or live-only when <= 0).
// Historical events are streamed directly from the on-disk B+ tree leaf chain.
func (s *Store) Watch(key, rangeEnd string, startRev int64, prevKV bool) (*Watcher, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextWatchID++
	id := s.nextWatchID
	curRev := s.currentRev

	w := newWatcher(s, id, key, rangeEnd, prevKV)
	if s.closed {
		w.enqueue(WatchEventBatch{
			WatchID:      id,
			Revision:     curRev,
			Canceled:     true,
			CancelReason: ErrClosed.Error(),
		}, true)
		return w, curRev
	}

	if startRev > 0 && startRev < s.compactRev {
		w.enqueue(WatchEventBatch{
			WatchID:         id,
			Revision:        curRev,
			CompactRevision: s.compactRev,
			Canceled:        true,
			CancelReason:    ErrCompacted.Error(),
		}, true)
		return w, curRev
	}

	if startRev > 0 && startRev <= curRev {
		s.replayHistoricalWatchLocked(w, key, rangeEnd, startRev, curRev, prevKV)
	}

	s.watchers[id] = w
	return w, curRev
}

func (s *Store) replayHistoricalWatchLocked(w *Watcher, key, rangeEnd string, startRev, curRev int64, prevKV bool) {
	var (
		batchRev    int64
		batchEvents []Event
	)
	flush := func() {
		if len(batchEvents) > 0 {
			w.enqueue(WatchEventBatch{
				WatchID:  w.id,
				Revision: batchRev,
				Events:   batchEvents,
			}, false)
			batchEvents = nil
		}
	}

	startKey := backend.RevKey{Main: uint64(startRev), Sub: 0}
	endKey := backend.RevKey{Main: uint64(curRev) + 1, Sub: 0}
	_ = s.db.Scan(startKey, endKey, func(rk backend.RevKey, raw []byte) bool {
		rec, err := decodeMVCCRecord(raw)
		if err != nil {
			return false
		}
		if !inRange(rec.kv.Key, key, rangeEnd) {
			return true
		}

		rev := int64(rk.Main)
		if len(batchEvents) > 0 && rev != batchRev {
			flush()
		}
		batchRev = rev

		evType := EventPut
		if rec.tombstone {
			evType = EventDelete
		}
		ev := Event{
			Type: evType,
			KV:   rec.kv,
		}
		if prevKV && rev > 1 {
			if prevRK, ok := s.index.Get(rec.kv.Key, rev-1); ok {
				if pkv, found, err := s.getKVLocked(prevRK); err == nil && found {
					prevCopy := pkv
					ev.PrevKV = &prevCopy
				}
			}
		}
		batchEvents = append(batchEvents, ev)
		return true
	})
	flush()
}

func (s *Store) removeWatcher(id int64) {
	s.mu.Lock()
	delete(s.watchers, id)
	s.mu.Unlock()
}

func (s *Store) notifyWatchersLocked(rev int64, events []Event) {
	for _, w := range s.watchers {
		if matched := filterEvents(events, w.key, w.rangeEnd, w.prevKV); len(matched) > 0 {
			w.enqueue(WatchEventBatch{
				WatchID:  w.id,
				Revision: rev,
				Events:   matched,
			}, false)
		}
	}
}

func filterEvents(events []Event, key, rangeEnd string, includePrevKV bool) []Event {
	var matched []Event
	for _, ev := range events {
		if !inRange(ev.KV.Key, key, rangeEnd) {
			continue
		}
		copied := Event{
			Type: ev.Type,
			KV:   ev.KV,
		}
		if includePrevKV && ev.PrevKV != nil {
			prevCopy := *ev.PrevKV
			copied.PrevKV = &prevCopy
		}
		matched = append(matched, copied)
	}
	return matched
}
