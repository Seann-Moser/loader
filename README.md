# loader

A lightweight, rate-limited concurrent worker utility for Go.

`loader` helps you:

* Process items with controlled concurrency
* Enforce a global rate limit
* Stop after a duration or message count
* Optionally show progress output
* Safely connect producers (DB/API/etc) to consumers (SQS/Kafka/etc)

It’s designed for tasks like:

* Publishing to **SQS / Kafka**
* Hitting external **APIs**
* Writing to **Redis**
* Load testing downstream systems

---

## Installation

```bash
go get github.com/SeannMoser/loader
```

---

## Quick Example

Rate-limit processing to **50 operations per second** for **10 seconds**:

```go
package main

import (
	"context"
	"time"

	"github.com/Seann-Moser/loader"
)

func main() {
	ctx := context.Background()

	l := loader.NewLoader(
		50, time.Second,               // 50 per second
		loader.WithDuration(10*time.Second),
		loader.WithMaxWorkers(32),
		loader.WithProgress(true),
	)

	l.Process(ctx, func(ctx context.Context) {
		// Do work here
	})
}
```

---

# Core Concepts

## Loader

`Loader` controls:

* Global rate limit
* Worker ramp-up
* Duration limit (optional)
* Message send limit (optional)
* Progress output (optional)

### Constructor

```go
loader.NewLoader(limit int, per time.Duration, opts ...Option)
```

Example:

```go
l := loader.NewLoader(
	100, time.Second,
	loader.WithDuration(30*time.Second),
	loader.WithMsgSendLimit(10_000),
	loader.WithMaxWorkers(64),
	loader.WithProgress(true),
)
```

---

## Process (Simple Work Loop)

Use this when you already have the work and just want to rate-limit it.

```go
l.Process(ctx, func(ctx context.Context) {
	sendToKafka()
})
```

---

# Channel Helpers

These helpers connect a **producer** (DB/API/etc) to a **rate-limited processor**.

---

## Pull Style — `ProcessChannel`

Best when you fetch one item at a time (API pagination, DB cursor, etc.)

### Signature

```go
func ProcessChannel[T any](
	ctx context.Context,
	loader *Loader,
	load func(ctx context.Context) (T, error),
	process func(ctx context.Context, data T) error,
) error
```

---

### Example: DB → Kafka

```go
err := loader.ProcessChannel(
	ctx,
	l,
	func(ctx context.Context) (User, error) {
		return fetchNextUser(ctx)
	},
	func(ctx context.Context, u User) error {
		return publishToKafka(ctx, u)
	},
)
```

Stop production cleanly:

```go
return loader.ErrDone
```

---

### Example: API → SQS

```go
loader.ProcessChannel(
	ctx,
	l,
	func(ctx context.Context) (Payload, error) {
		return fetchFromAPI(ctx)
	},
	func(ctx context.Context, p Payload) error {
		return sendToSQS(ctx, p)
	},
)
```

---

## Stream Style — `ProcessStream`

Best when your producer naturally loops and pushes many items.

### Signature

```go
func ProcessStream[T any](
	ctx context.Context,
	loader *Loader,
	load func(ctx context.Context, out chan<- T) error,
	process func(ctx context.Context, data T) error,
) error
```

---

### Example: Redis → External API

```go
loader.ProcessStream(
	ctx,
	l,
	func(ctx context.Context, out chan<- string) error {
		for {
			msg, err := redisClient.BLPop(ctx, 0, "queue").Result()
			if err != nil {
				return err
			}
			out <- msg[1]
		}
	},
	func(ctx context.Context, msg string) error {
		return callExternalAPI(ctx, msg)
	},
)
```

---

# Options

| Option                               | Description                        |
| ------------------------------------ | ---------------------------------- |
| `WithDuration(d time.Duration)`      | Stop after duration                |
| `WithMsgSendLimit(n int)`            | Stop after N calls                 |
| `WithMaxWorkers(n int)`              | Max concurrent workers             |
| `WithProgress(bool)`                 | Enable console progress output     |
| `WithProgressWriter(io.Writer)`      | Custom progress output destination |
| `WithProgressEvery(d time.Duration)` | Update interval                    |

---

# Progress Output

When enabled:

```go
loader.WithProgress(true)
```

You’ll see something like:

```
[██████████          ] elapsed=5s/10s calls=512 workers=8 rate=51.2/s
```

---

# When To Use Which Pattern

| Situation                       | Use              |
| ------------------------------- | ---------------- |
| DB pagination                   | `ProcessChannel` |
| API page-by-page                | `ProcessChannel` |
| Generating synthetic load       | `ProcessStream`  |
| Reading from queue continuously | `ProcessStream`  |
| Pure fire-and-forget loop       | `Loader.Process` |

---

# Best Practices

- Always respect `ctx` in `load` and `process`
- Return `loader.ErrDone` to stop gracefully
- Set `WithMaxWorkers` if `process()` may block
- Use `WithMsgSendLimit` for load tests
-  Use `WithDuration` for timed stress runs

---

# Example: Load Test 5,000 API Calls at 100/sec

```go
l := loader.NewLoader(
	100, time.Second,
	loader.WithMsgSendLimit(5000),
	loader.WithProgress(true),
)

loader.ProcessChannel(
	ctx,
	l,
	func(ctx context.Context) (int, error) {
		return 1, nil
	},
	func(ctx context.Context, _ int) error {
		return callAPI(ctx)
	},
)
```

