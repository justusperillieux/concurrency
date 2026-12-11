package concurrency

import (
	"context"
	"sync"
	"time"
)

// KeyedLimiter provides an independent token bucket for each key. It is
// safe for concurrent use. Keys must be valid Go map keys and equal to
// themselves.
type KeyedLimiter[K comparable] struct {
	mu      sync.Mutex
	rate    float64
	burst   int
	buckets map[K]*keyedBucket
}

type keyedBucket struct {
	limiter *Limiter
	users   int
}

// NewKeyedLimiter creates full buckets on first use, each refilling
// at rate up to burst. It returns ErrInvalidLimit if rate is non-positive or
// NaN, or burst is non-positive. A rate of positive infinity is unlimited.
func NewKeyedLimiter[K comparable](rate float64, burst int) (*KeyedLimiter[K], error) {
	if !validRate(rate) || rate == 0 || burst <= 0 {
		return nil, ErrInvalidLimit
	}
	return &KeyedLimiter[K]{rate: rate, burst: burst, buckets: make(map[K]*keyedBucket)}, nil
}

// TryAcquire takes n tokens immediately for key when available and no caller
// is queued ahead. It returns false for invalid n or insufficient tokens.
func (l *KeyedLimiter[K]) TryAcquire(key K, n int) bool {
	bucket := l.useBucket(key)
	defer l.unuseBucket(bucket)
	return bucket.limiter.TryAcquire(n)
}

// Wait takes n tokens for key, waiting in FIFO order until available or until
// ctx is done. It returns ErrInvalidLimit for invalid n and returns
// context.Cause(ctx) if cancellation is observed before the tokens are granted.
func (l *KeyedLimiter[K]) Wait(ctx context.Context, key K, n int) error {
	bucket := l.useBucket(key)
	defer l.unuseBucket(bucket)
	return bucket.limiter.Wait(ctx, n)
}

// PruneIdle removes fully refilled buckets without active calls and returns
// the number removed. Call it periodically when keys can fall out of use.
func (l *KeyedLimiter[K]) PruneIdle() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	pruned := 0
	now := time.Now()
	for key, bucket := range l.buckets {
		if bucket.users != 0 {
			continue
		}
		limiter := bucket.limiter
		limiter.mu.Lock()
		limiter.advanceLocked(now)
		full := limiter.tokens == float64(l.burst)
		limiter.mu.Unlock()
		if full {
			delete(l.buckets, key)
			pruned++
		}
	}
	return pruned
}

func (l *KeyedLimiter[K]) useBucket(key K) *keyedBucket {
	if key != key {
		panic("concurrency: key must equal itself")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	bucket := l.buckets[key]
	if bucket == nil {
		limiter, _ := NewLimiter(l.rate, l.burst)
		bucket = &keyedBucket{limiter: limiter}
		l.buckets[key] = bucket
	}
	bucket.users++
	return bucket
}

func (l *KeyedLimiter[K]) unuseBucket(bucket *keyedBucket) {
	l.mu.Lock()
	defer l.mu.Unlock()
	bucket.users--
}
