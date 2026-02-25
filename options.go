package loader

import (
	"io"
	"time"
)

type Option func(*Loader)

func WithDuration(d time.Duration) Option {
	return func(l *Loader) { l.duration = d }
}

func WithMsgSendLimit(n int) Option {
	return func(l *Loader) { l.msgSendLimit = int64(n) }
}

func WithMaxWorkers(n int) Option {
	return func(l *Loader) {
		if n < 1 {
			n = 1
		}
		l.maxWorkers = n
	}
}

func WithRampInterval(d time.Duration) Option {
	return func(l *Loader) {
		if d > 0 {
			l.rampInterval = d
		}
	}
}

func WithProgress(enabled bool) Option {
	return func(l *Loader) { l.progressEnabled = enabled }
}

func WithProgressWriter(w io.Writer) Option {
	return func(l *Loader) {
		if w != nil {
			l.progressOut = w
		}
	}
}

func WithProgressEvery(d time.Duration) Option {
	return func(l *Loader) {
		if d > 0 {
			l.progressEvery = d
		}
	}
}
