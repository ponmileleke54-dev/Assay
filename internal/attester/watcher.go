// Package attester contains the long-lived transition watcher for the
// attestation pipeline.
package attester

import (
	"context"
	"time"
)

// Severity is the watcher's ordered severity value.
type Severity uint32

const (
	Clear Severity = iota
	Low
	Medium
	High
	Critical
	Unevaluated
)

// SeverityScanner reads the current severity for the watched issuer.
type SeverityScanner interface {
	Severity(context.Context) (Severity, error)
}

// SeverityTransitionLogger records a severity change.
type SeverityTransitionLogger interface {
	LogSeverityTransition(context.Context, Severity, Severity) error
}

// SeverityLoggerFunc adapts a function to SeverityTransitionLogger.
type SeverityLoggerFunc func(context.Context, Severity, Severity) error

func (f SeverityLoggerFunc) LogSeverityTransition(ctx context.Context, before, after Severity) error {
	return f(ctx, before, after)
}

// Watcher periodically compares severity readings and logs transitions.
type Watcher struct {
	Scanner  SeverityScanner
	Logger   SeverityTransitionLogger
	Interval time.Duration
}

// NewWatcher builds a watcher for a severity scanner and transition logger.
func NewWatcher(scanner SeverityScanner, interval time.Duration, logger SeverityTransitionLogger) *Watcher {
	return &Watcher{Scanner: scanner, Logger: logger, Interval: interval}
}

// Run establishes the initial severity, then watches for changes until ctx is
// cancelled. A cancelled context is a clean stop and Run returns nil.
func (w *Watcher) Run(ctx context.Context) error {
	if w == nil || w.Scanner == nil {
		return nil
	}
	interval := w.Interval
	if interval <= 0 {
		interval = time.Second
	}

	before, err := w.Scanner.Severity(ctx)
	if err != nil {
		return err
	}
	if before == Unevaluated {
		return nil
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			after, err := w.Scanner.Severity(ctx)
			if err != nil {
				return err
			}
			if after == Unevaluated || after == before {
				continue
			}
			if w.Logger != nil {
				if err := w.Logger.LogSeverityTransition(ctx, before, after); err != nil {
					return err
				}
			}
			before = after
		}
	}
}
