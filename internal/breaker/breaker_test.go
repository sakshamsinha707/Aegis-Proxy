package breaker

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCircuitBreakerTransitions(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var transitions []string

	cb := New(Options{
		Name:                "orders/127.0.0.1:9001",
		FailureThreshold:    3,
		SuccessThreshold:    2,
		OpenTimeout:         10 * time.Second,
		HalfOpenMaxRequests: 1,
		Now:                 func() time.Time { return now },
		OnStateChange: func(name string, from, to State) {
			transitions = append(transitions, from.String()+"->"+to.String())
		},
	})

	if cb.State() != StateClosed {
		t.Fatalf("expected initial state closed, got %s", cb.State())
	}

	// 2 failures followed by 1 success must reset consecutive failure count.
	for i := 0; i < 2; i++ {
		tk, err := cb.Allow()
		if err != nil {
			t.Fatal(err)
		}
		cb.RecordFailure(tk)
	}
	tkOK, err := cb.Allow()
	if err != nil {
		t.Fatal(err)
	}
	cb.RecordSuccess(tkOK)
	if cb.State() != StateClosed {
		t.Fatalf("expected closed after reset, got %s", cb.State())
	}

	for i := 0; i < 3; i++ {
		tk, err := cb.Allow()
		if err != nil {
			t.Fatal(err)
		}
		cb.RecordFailure(tk)
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected open after 3 failures, got %s", cb.State())
	}
	if _, err := cb.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen while open, got %v", err)
	}

	// Advance clock past OpenTimeout -> first Allow transitions Open -> HalfOpen.
	now = now.Add(11 * time.Second)
	probe1, err := cb.Allow()
	if err != nil {
		t.Fatalf("expected probe1 to be allowed, got %v", err)
	}
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected half-open, got %s", cb.State())
	}
	// Concurrent second request while probe1 is in-flight must fast-fail.
	if _, err := cb.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen for concurrent half-open request, got %v", err)
	}

	cb.RecordFailure(probe1)
	if cb.State() != StateOpen {
		t.Fatalf("expected open after failed half-open probe, got %s", cb.State())
	}

	now = now.Add(11 * time.Second)
	for i := 0; i < 2; i++ {
		p, err := cb.Allow()
		if err != nil {
			t.Fatalf("probe %d failed: %v", i, err)
		}
		cb.RecordSuccess(p)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected closed after 2 successful probes, got %s", cb.State())
	}

	want := []string{
		"closed->open",
		"open->half-open",
		"half-open->open",
		"open->half-open",
		"half-open->closed",
	}
	if len(transitions) != len(want) {
		t.Fatalf("transitions = %v, want %v", transitions, want)
	}
	for i := range want {
		if transitions[i] != want[i] {
			t.Errorf("transition[%d] = %q, want %q", i, transitions[i], want[i])
		}
	}
}

func TestStaleGenerationIgnored(t *testing.T) {
	now := time.Now()
	cb := New(Options{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		OpenTimeout:      5 * time.Second,
		Now:              func() time.Time { return now },
	})

	staleTicket, _ := cb.Allow()

	// Trip and recover the breaker to advance generations.
	for i := 0; i < 2; i++ {
		tk, _ := cb.Allow()
		cb.RecordFailure(tk)
	}
	now = now.Add(6 * time.Second)
	probe, _ := cb.Allow()
	cb.RecordSuccess(probe)
	if cb.State() != StateClosed {
		t.Fatalf("expected closed, got %s", cb.State())
	}

	// Stale ticket settling late must not re-open or corrupt the new Closed generation.
	cb.RecordFailure(staleTicket)
	tkNew, _ := cb.Allow()
	cb.RecordFailure(tkNew) // Only 1 failure in current generation (threshold is 2).
	if cb.State() != StateClosed {
		t.Fatalf("stale ticket corrupted current generation; state=%s", cb.State())
	}
}

func TestHalfOpenCancelReleasesSlotAndConcurrency(t *testing.T) {
	var nowNS atomic.Int64
	nowNS.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())

	cb := New(Options{
		FailureThreshold:    1,
		SuccessThreshold:    1,
		OpenTimeout:         time.Second,
		HalfOpenMaxRequests: 1,
		Now:                 func() time.Time { return time.Unix(0, nowNS.Load()).UTC() },
	})

	tk, _ := cb.Allow()
	cb.RecordFailure(tk)
	nowNS.Add(int64(2 * time.Second))

	probe, err := cb.Allow()
	if err != nil {
		t.Fatal(err)
	}
	// Client canceled before upstream responded; must free Half-Open slot without opening.
	cb.Cancel(probe)
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected half-open after cancel, got %s", cb.State())
	}

	probe2, err := cb.Allow()
	if err != nil {
		t.Fatalf("expected slot freed after Cancel, got %v", err)
	}
	cb.RecordSuccess(probe2)

	// Concurrency stress check for -race, advancing the atomic clock past
	// OpenTimeout so Open -> Half-Open -> Closed transitions happen concurrently.
	var wg sync.WaitGroup
	var okCount atomic.Int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if j%10 == 0 {
					nowNS.Add(int64(1500 * time.Millisecond))
				}
				tkt, err := cb.Allow()
				if err != nil {
					nowNS.Add(int64(250 * time.Millisecond))
					continue
				}
				if (id+j)%7 == 0 {
					cb.RecordFailure(tkt)
				} else {
					cb.RecordSuccess(tkt)
					okCount.Add(1)
				}
			}
		}(i)
	}
	wg.Wait()
	if okCount.Load() == 0 {
		t.Fatal("expected at least some requests to succeed")
	}
}
