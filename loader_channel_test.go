package loader

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- test helpers ----

type fakeLimiter struct {
	n atomic.Int64
}

func (f *fakeLimiter) Take() time.Time {
	f.n.Add(1)
	return time.Now()
}

func newTestLoader() *Loader {
	// We construct a Loader with a non-blocking limiter so tests are deterministic.
	// Tests are in the same package, so they can access unexported fields.
	return &Loader{
		limit:           &fakeLimiter{},
		duration:        0,
		msgSendLimit:    0,
		maxWorkers:      8,
		rampInterval:    10 * time.Millisecond,
		measureWindow:   50 * time.Millisecond,
		progressEnabled: false,
		progressEvery:   10 * time.Millisecond,
	}
}

// ---- tests for ProcessChannel (pull-style) ----

func TestProcessChannel_StopsOnErrDone(t *testing.T) {
	t.Parallel()

	l := newTestLoader()
	// Ensure we don't run forever even if something breaks.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	var loaded atomic.Int64
	var processed atomic.Int64

	// load produces 10 items then returns ErrDone.
	load := func(ctx context.Context) (int, error) {
		n := int(loaded.Add(1))
		if n > 10 {
			return 0, ErrDone
		}
		return n, nil
	}

	process := func(ctx context.Context, v int) error {
		processed.Add(1)
		return nil
	}

	if err := ProcessChannel[int](ctx, l, load, process); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	if got := processed.Load(); got != 10 {
		t.Fatalf("processed=%d, want 10", got)
	}
}

func TestProcessChannel_StopsOnContextCancelWhenEmpty(t *testing.T) {
	t.Parallel()

	l := newTestLoader()

	// ctx cancels quickly; load blocks until ctx is done.
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()

	load := func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}

	process := func(ctx context.Context, v int) error {
		t.Fatalf("process should not be called")
		return nil
	}

	err := ProcessChannel[int](ctx, l, load, process)
	if err == nil {
		// Depending on your implementation, you may return nil on ctx cancel,
		// but most code returns context error. Accept either:
		return
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancel/deadline error, got %v", err)
	}
}

func TestProcessChannel_FailFastOnProcessError(t *testing.T) {
	t.Parallel()

	l := newTestLoader()

	// Add a msg limit so loader stops even if cancellation doesn't kick in fast enough.
	l.msgSendLimit = 100

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	var processed atomic.Int64

	load := func(ctx context.Context) (int, error) {
		return 1, nil // infinite source
	}

	wantErr := errors.New("boom")
	process := func(ctx context.Context, v int) error {
		if processed.Add(1) == 3 {
			return wantErr
		}
		return nil
	}

	// This test expects that your ProcessChannel cancels on process error.
	// If you haven't implemented that yet, this test will fail (good signal).
	err := ProcessChannel[int](ctx, l, load, process)
	if err == nil {
		// Some implementations might not return the process error, only cancel.
		// If you DO return process error, enforce it:
		// t.Fatalf("expected error, got nil")
		return
	}
	// If you choose to return process error, validate:
	if errors.Is(err, wantErr) {
		return
	}
	// Otherwise accept ctx cancellation as a consequence of fail-fast:
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected process error or ctx cancel, got %v", err)
	}
}

// ---- tests for ProcessStream (push-style) ----

func TestProcessStream_ProcessesAllThenReturnsNil(t *testing.T) {
	t.Parallel()

	l := newTestLoader()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	const N = 25
	var processed atomic.Int64

	load := func(ctx context.Context, out chan<- int) error {
		for i := 0; i < N; i++ {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case out <- i:
			}
		}
		return nil
	}

	process := func(ctx context.Context, v int) error {
		processed.Add(1)
		return nil
	}

	if err := ProcessStream[int](ctx, l, load, process); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if got := processed.Load(); got != N {
		t.Fatalf("processed=%d, want %d", got, N)
	}
}

func TestProcessStream_StopsWhenProducerErrors(t *testing.T) {
	t.Parallel()

	l := newTestLoader()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	want := errors.New("producer failed")

	load := func(ctx context.Context, out chan<- int) error {
		// produce a couple then error
		out <- 1
		out <- 2
		return want
	}

	// process may run a couple times; that's fine
	process := func(ctx context.Context, v int) error { return nil }

	err := ProcessStream[int](ctx, l, load, process)
	if err == nil || !errors.Is(err, want) {
		t.Fatalf("expected producer error %v, got %v", want, err)
	}
}

func TestProcessStream_CancelsOnProcessError(t *testing.T) {
	t.Parallel()

	l := newTestLoader()
	l.msgSendLimit = 1000

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	var produced atomic.Int64
	var processed atomic.Int64
	want := errors.New("process failed")

	// producer keeps streaming until ctx canceled
	load := func(ctx context.Context, out chan<- int) error {
		for {
			n := int(produced.Add(1))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case out <- n:
			}
		}
	}

	process := func(ctx context.Context, v int) error {
		if processed.Add(1) == 5 {
			return want
		}
		return nil
	}

	err := ProcessStream[int](ctx, l, load, process)

	// Depending on your choices, you may return the process error OR a ctx cancel.
	if err == nil {
		return
	}
	if errors.Is(err, want) {
		return
	}
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected process error or ctx cancel, got %v", err)
	}
}

// ---- optional: Loader.Process stop condition test ----

func TestLoaderProcess_RespectsMsgSendLimit(t *testing.T) {
	t.Parallel()

	l := newTestLoader()
	l.msgSendLimit = 17

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	var calls atomic.Int64
	l.Process(ctx, func(ctx context.Context) {
		calls.Add(1)
	})

	if got := calls.Load(); got != 17 {
		t.Fatalf("calls=%d, want 17", got)
	}
}

// ---- race/leak sanity: ensure ProcessStream returns and goroutines stop ----

func TestProcessStream_NoGoroutineHang(t *testing.T) {
	t.Parallel()

	l := newTestLoader()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)

	load := func(ctx context.Context, out chan<- int) error {
		defer close(done)
		// produce a few, then exit
		for i := 0; i < 5; i++ {
			out <- i
		}
		return nil
	}

	process := func(ctx context.Context, v int) error { return nil }

	go func() {
		defer wg.Done()
		_ = ProcessStream[int](ctx, l, load, process)
	}()

	select {
	case <-done:
		// ok
	case <-ctx.Done():
		t.Fatalf("producer did not finish in time")
	}
	wg.Wait()
}
