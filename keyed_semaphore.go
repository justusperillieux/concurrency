package concurrency

import (
	"context"
	"sync"
)

// KeyedSemaphore limits concurrent work independently for each key. It is
// safe for concurrent use. Keys must be valid Go map keys and equal to
// themselves.
type KeyedSemaphore[K comparable] struct {
	mu      sync.Mutex
	limit   int
	entries map[K]*keyedSemaphoreEntry
}

type keyedSemaphoreEntry struct {
	admission *Adaptive
	users     int
}

// NewKeyedSemaphore sets the maximum concurrent permits per key. It returns
// ErrInvalidLimit if limit is non-positive.
func NewKeyedSemaphore[K comparable](limit int) (*KeyedSemaphore[K], error) {
	if limit <= 0 {
		return nil, ErrInvalidLimit
	}
	return &KeyedSemaphore[K]{limit: limit, entries: make(map[K]*keyedSemaphoreEntry)}, nil
}

// Acquire waits in FIFO order for a permit for key and returns an idempotent
// release function. If ctx is done before the permit is granted, Acquire
// returns context.Cause(ctx) and a nil release function.
func (s *KeyedSemaphore[K]) Acquire(ctx context.Context, key K) (release func(), err error) {
	entry := s.useEntry(key)
	permit, err := entry.admission.Acquire(ctx)
	if err != nil {
		s.unuseEntry(key, entry)
		return nil, err
	}
	return s.release(key, entry, permit), nil
}

// TryAcquire returns an idempotent release function if it can acquire a
// permit immediately without going ahead of queued callers. Otherwise it
// returns nil and false.
func (s *KeyedSemaphore[K]) TryAcquire(key K) (release func(), ok bool) {
	entry := s.useEntry(key)
	permit, ok := entry.admission.TryAcquire()
	if !ok {
		s.unuseEntry(key, entry)
		return nil, false
	}
	return s.release(key, entry, permit), true
}

func (s *KeyedSemaphore[K]) useEntry(key K) *keyedSemaphoreEntry {
	if key != key {
		panic("concurrency: key must equal itself")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.entries[key]
	if entry == nil {
		admission, _ := NewAdaptive(AdaptiveOptions{Min: s.limit, Max: s.limit})
		entry = &keyedSemaphoreEntry{admission: admission}
		s.entries[key] = entry
	}
	entry.users++
	return entry
}

func (s *KeyedSemaphore[K]) release(key K, entry *keyedSemaphoreEntry, permit Permit) func() {
	return sync.OnceFunc(func() {
		permit.Release(Failure)
		s.unuseEntry(key, entry)
	})
}

func (s *KeyedSemaphore[K]) unuseEntry(key K, entry *keyedSemaphoreEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.users--
	if entry.users == 0 {
		delete(s.entries, key)
	}
}
