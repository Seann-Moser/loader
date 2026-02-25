package loader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/ratelimit"
)

type Loader struct {
	limit ratelimit.Limiter

	// Optional stop conditions (0 means disabled)
	duration     time.Duration
	msgSendLimit int64

	// Worker ramping
	maxWorkers   int
	rampInterval time.Duration
	// how long of a window to measure throughput
	measureWindow time.Duration

	targetLimit  int
	targetPeriod time.Duration

	// Progress output
	progressEnabled bool
	progressOut     io.Writer
	progressEvery   time.Duration
	once            sync.Once
	done            chan struct{}
	finished        atomic.Bool
}

func NewLoader(limit int, duration time.Duration, opts ...Option) *Loader {
	l := &Loader{
		limit:        ratelimit.New(limit, ratelimit.Per(duration)),
		targetPeriod: duration,
		targetLimit:  limit,
		// defaults
		duration:      0,
		msgSendLimit:  0,
		maxWorkers:    64,
		rampInterval:  300 * time.Millisecond,
		measureWindow: 1 * time.Second,
		progressOut:   os.Stdout,
		progressEvery: 200 * time.Millisecond,
		done:          make(chan struct{}),
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

var ErrDone = errors.New("done")

func ProcessChannel[T any](
	ctx context.Context,
	loader *Loader,
	load func(ctx context.Context) (T, error),       // returns next item
	process func(ctx context.Context, data T) error, // does the side effect
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	c := make(chan T, 100)
	errCh := make(chan error, 1)
	go func() {
		<-loader.done
		close(c)
		cancel()
		errCh <- nil
		close(errCh)
	}()
	// Producer
	go func() {
		for {
			v, err := load(ctx)
			if err != nil {
				// ErrDone means graceful completion.
				if errors.Is(err, ErrDone) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					select {
					case errCh <- nil:
					default:
						slog.Error("context is canceled")
					}
				} else {
					select {
					case errCh <- err:
					default:
						slog.Error("context is canceled")
					}
				}
				return
			}

			select {
			case <-ctx.Done():
				select {
				case errCh <- ctx.Err():
				default:
					slog.Error("context is canceled")
				}

				return
			case c <- v:
			}
		}
	}()

	// Consumers (rate-limited by loader)
	loader.Process(ctx, func(ctx context.Context) {
		select {
		case <-ctx.Done():
			return
		case v, ok := <-c:
			if !ok {
				cancel() // stop workers
				return
			}
			_ = process(ctx, v) // optionally: handle error and cancel
		}
	})

	// Return producer error (or nil)
	select {
	case err := <-errCh:
		return err
	default:

	}
	return nil
}

func ProcessStream[T any](
	ctx context.Context,
	loader *Loader,
	load func(ctx context.Context, out chan<- T) error, // producer loop
	process func(ctx context.Context, data T) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	c := make(chan T, 100)
	errCh := make(chan error, 1)
	go func() {
		<-loader.done
		close(c)
		cancel()
	}()
	go func() {
		if err := load(ctx, c); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	loader.Process(ctx, func(ctx context.Context) {
		select {
		case <-ctx.Done():
			return
		case v, ok := <-c:
			if !ok {
				cancel()
				return
			}
			if err := process(ctx, v); err != nil {
				// fail fast option
				cancel()
			}
		}
	})

	select {
	case err := <-errCh:
		return err
	default:

	}
	return nil
}
func (l *Loader) Done() chan struct{} {
	return l.done
}

// Process repeatedly calls run(ctx) under a global rate limit.
// Stops when:
// - ctx is canceled, OR
// - duration elapses (if l.duration > 0), OR
// - msgSendLimit calls have been made (if l.msgSendLimit > 0).
func (l *Loader) Process(ctx context.Context, run func(ctx context.Context)) {
	if run == nil {
		return
	}
	if l.finished.Load() {
		return
	}
	start := time.Now()
	var deadline time.Time
	if l.duration > 0 {
		deadline = start.Add(l.duration)
	}

	var calls atomic.Int64
	var activeWorkers atomic.Int64

	// We use our own cancel so duration/limit can stop workers too.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Shared “should stop?” function
	shouldStop := func() bool {
		if err := ctx.Err(); err != nil {
			return true
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return true
		}
		if l.msgSendLimit > 0 && calls.Load() >= l.msgSendLimit {
			return true
		}

		return false
	}

	// Worker body
	worker := func() {
		activeWorkers.Add(1)
		defer activeWorkers.Add(-1)
		defer func() {
			sync.OnceFunc(func() {
				l.finished.Store(true)
				l.done <- struct{}{}
			},
			)

		}()
		for {
			if shouldStop() {
				return
			}

			// Global pacing (shared limiter)
			l.limit.Take()

			if shouldStop() {
				return
			}

			// Claim a “slot” against msgSendLimit, if enabled.
			if l.msgSendLimit > 0 {
				n := calls.Add(1)
				if n > l.msgSendLimit {
					// We went past the limit; undo and stop.
					calls.Add(-1)
					cancel()
					return
				}
			} else {
				calls.Add(1)
			}

			run(ctx)
		}
	}

	var wg sync.WaitGroup

	// Start with 1 worker
	startWorker := func() {
		if l.finished.Load() {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker()
		}()
	}
	startWorker()

	// Progress printer (optional, no deps)
	if l.progressEnabled {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(l.progressEvery)
			defer t.Stop()

			for {
				select {
				case <-ctx.Done():
					l.printProgress(start, deadline, calls.Load(), activeWorkers.Load(), true)
					return
				case <-t.C:
					l.printProgress(start, deadline, calls.Load(), activeWorkers.Load(), false)
					if shouldStop() {
						cancel()
					}
				}
			}
		}()
	}

	// Ramping controller:
	// If observed throughput is below the target (and we haven’t hit maxWorkers),
	// add a worker. This helps when run() takes longer than the limiter interval.
	wg.Add(1)
	go func() {
		defer wg.Done()

		targetPerSec := l.estimateTargetPerSec()
		if targetPerSec <= 0 {
			return
		}

		t := time.NewTicker(l.rampInterval)
		defer t.Stop()

		var prevCalls int64 = calls.Load()
		prevTime := time.Now()

		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if shouldStop() {
					cancel()
					return
				}

				now := time.Now()
				curCalls := calls.Load()

				dc := curCalls - prevCalls
				dt := now.Sub(prevTime)
				if dt <= 0 {
					continue
				}

				observed := float64(dc) / dt.Seconds()

				prevCalls = curCalls
				prevTime = now

				// If we’re under target by a meaningful margin, add a worker.
				// (The limiter prevents overshooting the *rate*, workers just help fill it.)
				workers := int(activeWorkers.Load())
				if workers < 1 {
					workers = 1
				}

				// Require a little headroom before ramping
				if observed < targetPerSec*0.92 && workers < l.maxWorkers {
					startWorker()
				}
			}
		}
	}()

	// Stop on duration / msg limit without relying on progress/controller tick
	if !deadline.IsZero() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				cancel()
				return
			}
		}()
	}

	// Also stop if msg limit reached (fast path)
	if l.msgSendLimit > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(50 * time.Millisecond)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					if calls.Load() >= l.msgSendLimit {
						cancel()
						return
					}
				}
			}
		}()
	}

	wg.Wait()
}

// estimateTargetPerSec approximates rate limit as "limit per duration" in per-second terms.
// Note: uber/ratelimit doesn’t expose limit params, so we can’t read the original inputs back.
// If you want perfect accuracy here, store limit+duration fields yourself and compute directly.
func (l *Loader) estimateTargetPerSec() float64 {
	if l.targetLimit <= 0 || l.targetPeriod <= 0 {
		return 0
	}
	return float64(l.targetLimit) / l.targetPeriod.Seconds()
}

// ---- Progress rendering (simple, dependency-free) ----
func (l *Loader) printProgress(start time.Time, deadline time.Time, calls int64, workers int64, done bool) {
	out := l.progressOut
	if out == nil {
		return
	}

	elapsed := time.Since(start)
	var totalStr string
	var pct float64 = -1

	if !deadline.IsZero() {
		total := deadline.Sub(start)
		if total > 0 {
			pct = float64(elapsed) / float64(total)
			if pct < 0 {
				pct = 0
			}
			if pct > 1 {
				pct = 1
			}
		}
		totalStr = fmt.Sprintf("/%s", total.Truncate(time.Second))
	}

	rate := float64(calls) / maxNum(0.001, elapsed.Seconds())

	bar := ""
	if pct >= 0 {
		width := 24
		filled := int(pct * float64(width))
		if filled > width {
			filled = width
		}
		bar = fmt.Sprintf("[%s%s] ",
			strings.Repeat("█", filled),
			strings.Repeat(" ", width-filled),
		)
	}

	line := fmt.Sprintf(
		"\r%selapsed=%s%s calls=%d workers=%d rate=%.1f/s",
		bar,
		elapsed.Truncate(time.Second),
		totalStr,
		calls,
		workers,
		rate,
	)

	fmt.Fprint(out, line)
	if done {
		fmt.Fprint(out, "\n")
	}
}

func maxNum(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
