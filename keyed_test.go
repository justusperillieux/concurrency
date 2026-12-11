package concurrency

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"
)

// FR-CONC-36
func TestKeyedLimiterPrunesOnlyFullyRefilledIdleKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, err := NewKeyedLimiter[string](1, 2)
		if err != nil {
			t.Fatal(err)
		}
		if !limiter.TryAcquire("a", 2) || !limiter.TryAcquire("b", 1) {
			t.Fatal("keys did not have independent bursts")
		}
		time.Sleep(time.Second)
		if pruned := limiter.PruneIdle(); pruned != 1 {
			t.Fatalf("pruned %d buckets, want only the full one", pruned)
		}
		if limiter.TryAcquire("a", 2) || !limiter.TryAcquire("b", 2) {
			t.Fatal("pruning changed one of the token budgets")
		}
		time.Sleep(2 * time.Second)
		if pruned := limiter.PruneIdle(); pruned != 2 {
			t.Fatalf("pruned %d buckets after refill, want 2", pruned)
		}
	})
}

// FR-CONC-36
func TestKeyedLimiterRetainsWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter, err := NewKeyedLimiter[string](1, 2)
		if err != nil {
			t.Fatal(err)
		}
		if !limiter.TryAcquire("a", 2) {
			t.Fatal("initial burst unavailable")
		}
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(context.Canceled)
		head := make(chan error, 1)
		go func() { head <- limiter.Wait(ctx, "a", 2) }()
		synctest.Wait()

		time.Sleep(time.Second)
		if limiter.PruneIdle() != 0 || limiter.TryAcquire("a", 1) {
			t.Fatal("queued waiter lost its bucket or its priority")
		}
		cause := errors.New("request abandoned")
		cancel(cause)
		if err := <-head; !errors.Is(err, cause) {
			t.Fatalf("Wait error = %v, want %v", err, cause)
		}
		time.Sleep(time.Second)
		if limiter.PruneIdle() != 1 {
			t.Fatal("canceled waiter retained its refilled bucket")
		}
	})
}

// FR-CONC-37
func TestKeyedSemaphoreCleansUpAfterReleaseAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		semaphore, err := NewKeyedSemaphore[string](1)
		if err != nil {
			t.Fatal(err)
		}
		release, err := semaphore.Acquire(context.Background(), "a")
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		other, ok := semaphore.TryAcquire("b")
		if !ok {
			t.Fatal("first key exhausted capacity for another key")
		}
		other()

		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(context.Canceled)
		canceled := make(chan error, 1)
		go func() {
			done, err := semaphore.Acquire(ctx, "a")
			if done != nil {
				done()
			}
			canceled <- err
		}()
		synctest.Wait()

		nextCtx, cancelNext := context.WithCancel(context.Background())
		defer cancelNext()
		admitted := make(chan func(), 1)
		go func() {
			done, _ := semaphore.Acquire(nextCtx, "a")
			admitted <- done
		}()
		synctest.Wait()
		if _, ok := semaphore.TryAcquire("a"); ok {
			t.Fatal("acquired above per-key capacity")
		}
		cause := errors.New("request abandoned")
		cancel(cause)
		if err := <-canceled; !errors.Is(err, cause) {
			t.Fatalf("Acquire error = %v, want %v", err, cause)
		}
		release()
		next := <-admitted
		if next == nil {
			t.Fatal("next waiter did not get a release function")
		}
		release()
		if _, ok := semaphore.TryAcquire("a"); ok {
			t.Fatal("duplicate release let a second permit through")
		}
		next()
		if len(semaphore.entries) != 0 {
			t.Fatal("semaphore retained idle keys")
		}
	})
}

// FR-CONC-36, FR-CONC-37
func TestKeyedAdmissionRejectsInvalidLimits(t *testing.T) {
	for _, rate := range []float64{-1, 0, math.NaN()} {
		if _, err := NewKeyedLimiter[int](rate, 1); !errors.Is(err, ErrInvalidLimit) {
			t.Fatalf("NewKeyedLimiter(%v, 1) error = %v", rate, err)
		}
	}
	if _, err := NewKeyedLimiter[int](1, 0); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("NewKeyedLimiter(1, 0) error = %v", err)
	}
	if _, err := NewKeyedSemaphore[int](0); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("NewKeyedSemaphore(0) error = %v", err)
	}
}
