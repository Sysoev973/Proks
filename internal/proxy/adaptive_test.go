package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"proks/internal/predictor"
	"proks/internal/prefetcher"

	"github.com/prometheus/client_golang/prometheus"
)

func TestAdaptiveGate(t *testing.T) {
	reg := prometheus.NewRegistry()
	s := newShadowController(reg)
	s.gate = newAdaptiveGate(reg)
	now := time.Now()
	pair := templatePair{"/books/{id}", "/books/{id}/authors"}
	record := func(outcome string) { s.handle(shadowEvent{pair, outcome, now}) }
	for range 19 {
		record("expired")
	}
	if !s.gate.allow(pair, now) {
		t.Fatal("insufficient evidence")
	}
	record("evicted")
	if !s.gate.allow(templatePair{"/other", pair.to}, now) {
		t.Fatal("unrelated pair suppressed")
	}
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() {
			if s.gate.allow(pair, now) {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	if allowed.Load() != 10 {
		t.Fatalf("allowed %d", allowed.Load())
	}
	for range 30 {
		record("used")
	}
	if s.gate.allow(pair, now) {
		t.Fatal("exactly 60% should stay reduced")
	}
	record("used")
	if !s.gate.allow(pair, now) {
		t.Fatal("did not recover above 60%")
	}
	for range 100 {
		record("expired")
	}
	if s.gate.allow(pair, now) || !s.gate.allow(pair, now.Add(shadowTTL)) {
		t.Fatal("expiry")
	}
	s.sweep(now.Add(shadowTTL))
	if _, ok := s.gate.reduced.Load(pair); ok {
		t.Fatal("stale gate retained")
	}
}

func TestAdaptiveBeforeQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _ := observedHandler(t, 64)
		var err error
		h.routes, err = compileRoutes(libraryRoutes)
		if err != nil {
			t.Fatal(err)
		}
		h.routePredictor = predictor.NewMarkov()
		h.routePredictor.Update("/books/{id}", "/books/{id}/authors")
		h.EnableAdaptivePrefetch()
		defer h.observations.stop()
		h.SetPrefetchBudget(1)
		var calls int
		fail := false
		transport := h.httpClient.Transport
		h.httpClient.Transport = observationTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			resp, err := transport.RoundTrip(r)
			if fail {
				resp.StatusCode = 503
			}
			return resp, err
		})
		pf := prefetcher.NewAsyncPrefetcher(1, 8, time.Second, h.Prefetch, nil)
		h.prefetcher = pf
		defer pf.Stop()
		issue := func(i int, method, header string) {
			path := fmt.Sprintf("/books/%d", i)
			req := httptest.NewRequest(method, path, nil)
			if header != "" {
				req.Header.Set(header, "private")
			}
			h.maybePrefetchForRequest(context.Background(), req, path)
			synctest.Wait()
		}
		issue(1, "GET", "")
		if calls != 1 {
			t.Fatal("cold gate")
		}
		issue(1, "GET", "")
		for range 20 {
			h.observations.shadow.send("/books/{id}", "/books/{id}/authors", "expired")
		}
		synctest.Wait()
		issue(2, "POST", "")
		issue(2, "GET", "Cookie")
		issue(2, "GET", "Authorization")
		for i := range 19 {
			issue(i+10, "GET", "")
		}
		if pf.Snapshot().Enqueued != 1 || len(h.prefetchRequests) != 0 {
			t.Fatal("suppression must precede queue and request storage")
		}
		issue(100, "GET", "")
		if calls != 1 || pf.Snapshot().Enqueued != 2 {
			t.Fatal("probe bypassed exhausted budget")
		}
		time.Sleep(time.Second)
		fail = true
		for i := range 40 {
			issue(i+101, "GET", "")
		}
		if calls != 2 {
			t.Fatal("probe ignored failure pause")
		}
		fail = false
		time.Sleep(prefetchPauseOnError)
		for i := range 20 {
			issue(i+201, "GET", "")
		}
		if calls != 3 {
			t.Fatal("probe failed after pause")
		}
		for reason, want := range map[string]float64{"pause": 1, "budget": 1, "policy": 3, "cached": 1, "low_use": 76} {
			if got := labeledCounter(t, h.MetricsRegistry(), "proxy_prefetch_refused_total", "reason", reason); got != want {
				t.Fatalf("%s=%v want %v", reason, got, want)
			}
		}
	})
}
