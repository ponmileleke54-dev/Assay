package attester

import (
	"context"
	"sync"
	"testing"
	"time"
)

type fakeSeverityScanner struct {
	mu       sync.Mutex
	severity Severity
}

func (f *fakeSeverityScanner) Severity(context.Context) (Severity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.severity, nil
}

func (f *fakeSeverityScanner) set(severity Severity) {
	f.mu.Lock()
	f.severity = severity
	f.mu.Unlock()
}

type recordedTransition struct {
	before Severity
	after  Severity
}

type transitionRecorder struct {
	mu          sync.Mutex
	transitions []recordedTransition
}

func (r *transitionRecorder) LogSeverityTransition(_ context.Context, before, after Severity) error {
	r.mu.Lock()
	r.transitions = append(r.transitions, recordedTransition{before: before, after: after})
	r.mu.Unlock()
	return nil
}

func (r *transitionRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.transitions)
}

func TestWatcherRunLogsOneSeverityChangeAndStops(t *testing.T) {
	scanner := &fakeSeverityScanner{severity: Clear}
	recorder := &transitionRecorder{}
	watcher := NewWatcher(scanner, 5*time.Millisecond, recorder)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- watcher.Run(ctx) }()

	waitForScannerCall(t, scanner)
	scanner.set(Clear)
	time.Sleep(15 * time.Millisecond)
	if got := recorder.count(); got != 0 {
		t.Fatalf("unchanged severity logged %d transitions, want 0", got)
	}

	scanner.set(High)
	deadline := time.Now().Add(time.Second)
	for recorder.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := recorder.count(); got != 1 {
		t.Fatalf("severity change logged %d transitions, want 1", got)
	}

	scanner.set(High)
	time.Sleep(15 * time.Millisecond)
	if got := recorder.count(); got != 1 {
		t.Fatalf("unchanged severity logged another transition: got %d, want 1", got)
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error after cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}

	if got := recorder.count(); got != 1 {
		t.Fatalf("total logged transitions = %d, want 1", got)
	}
}

func waitForScannerCall(t *testing.T, scanner *fakeSeverityScanner) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for {
		if _, err := scanner.Severity(ctx); err != nil {
			t.Fatalf("scanner initial read: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatal("watcher did not start")
		default:
			return
		}
	}
}
