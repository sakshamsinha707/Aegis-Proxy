package proxy

import (
	"net/url"
	"sync"
	"testing"
)

func mustTarget(raw string) *Target {
	u, err := url.Parse(raw)
	if err != nil {
		panic(err)
	}
	return NewTarget(u, 1, nil, nil)
}

func TestRoundRobinSkipsUnhealthy(t *testing.T) {
	t1 := mustTarget("http://127.0.0.1:9001")
	t2 := mustTarget("http://127.0.0.1:9002")
	t3 := mustTarget("http://127.0.0.1:9003")
	t2.SetHealthy(false)

	lb := NewRoundRobinBalancer([]*Target{t1, t2, t3})
	counts := map[*Target]int{}
	for i := 0; i < 6; i++ {
		got := lb.Next()
		if got == nil {
			t.Fatal("expected non-nil target")
		}
		counts[got]++
	}

	if counts[t2] != 0 {
		t.Fatalf("expected unhealthy target t2 to receive 0 requests, got %d", counts[t2])
	}
	if counts[t1] != 3 || counts[t3] != 3 {
		t.Fatalf("expected even split (3,3), got (%d,%d)", counts[t1], counts[t3])
	}

	t1.SetHealthy(false)
	t3.SetHealthy(false)
	if got := lb.Next(); got != nil {
		t.Fatalf("expected nil when all targets are unhealthy, got %v", got.URL)
	}
}

func TestLeastConnectionsSelectionAndConcurrency(t *testing.T) {
	t1 := mustTarget("http://127.0.0.1:9001")
	t2 := mustTarget("http://127.0.0.1:9002")
	t3 := mustTarget("http://127.0.0.1:9003")

	rel1 := t1.Acquire()
	rel1b := t1.Acquire()
	rel2 := t2.Acquire()
	defer rel1()
	defer rel1b()
	defer rel2()

	lb := NewLeastConnectionsBalancer([]*Target{t1, t2, t3})
	if got := lb.Next(); got != t3 {
		t.Fatalf("expected t3 (0 active), got %v", got.URL)
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				target := lb.Next()
				if target == nil {
					t.Error("unexpected nil target")
					return
				}
				rel := target.Acquire()
				rel()
			}
		}()
	}
	wg.Wait()
}
