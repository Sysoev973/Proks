package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"proks/internal/cache"
	"proks/internal/events"
	"proks/internal/predictor"
	"proks/internal/prefetcher"
)

type observationTransport func(*http.Request) (*http.Response, error)

func (f observationTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func observedHandler(t *testing.T, capacity int) (*Handler, *cache.InMemoryCache) {
	t.Helper()
	c := cache.NewInMemoryCache(capacity, nil)
	policy := DefaultCachePolicy()
	policy.Routes = []Route{{Match: "/books/{id}"}}
	h, err := NewHandlerWithPolicy(c, predictor.NewMarkov(), noopPrefetcher{}, "http://local", policy)
	if err != nil {
		t.Fatal(err)
	}
	h.EnablePrefetchMetrics()
	h.httpClient.Transport = observationTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Cache-Control": {"public, max-age=60"}}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})
	return h, c
}

func checkCohort(t *testing.T, h *Handler, stored, pending int, want map[string]int) {
	t.Helper()
	families, err := h.MetricsRegistry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	var total, waiting, finished int
	for _, f := range families {
		for _, m := range f.Metric {
			var outcome string
			for _, l := range m.Label {
				if l.GetName() == "route" && l.GetValue() != "/books/{id}" && l.GetValue() != "other" {
					t.Fatalf("raw route: %s", l.GetValue())
				}
				if l.GetName() == "outcome" {
					outcome = l.GetValue()
				}
			}
			switch f.GetName() {
			case "proxy_prefetch_observations_total":
				total += int(m.GetCounter().GetValue())
			case "proxy_prefetch_pending":
				waiting += int(m.GetGauge().GetValue())
			case "proxy_prefetch_outcomes_total":
				n := int(m.GetCounter().GetValue())
				finished += n
				if want[outcome] != n {
					t.Errorf("%s = %d, want %d", outcome, n, want[outcome])
				}
			}
		}
	}
	if total != stored || waiting != pending || total != finished+waiting {
		t.Fatalf("stored=%d finished=%d pending=%d, want %d/%d", total, finished, waiting, stored, pending)
	}
}

func TestObservedFirstClientRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, c := observedHandler(t, 4)
		defer h.observations.stop()
		r := httptest.NewRequest("GET", "/books/98765", nil)
		key := BuildCacheKey(r)
		h.rememberPrefetchRequest(key, r)
		if err := h.Prefetch(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		// Probe and purge checks must not consume this observation.
		c.Get(t.Context(), key)
		c.Lookup(t.Context(), key)
		checkCohort(t, h, 1, 1, nil)
		if got := labeledCounter(t, h.MetricsRegistry(), "proxy_prefetch_observations_total", "route", "/books/{id}"); got != 1 {
			t.Fatal(got)
		}
		if h.observationRoute("/private/98765") != "other" {
			t.Fatal("unmatched route")
		}
		// The legacy callback has not run yet.
		start := make(chan struct{})
		for range 2 {
			go func() { <-start; h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/books/98765", nil)) }()
		}
		close(start)
		synctest.Wait()
		checkCohort(t, h, 1, 0, map[string]int{"used": 1})
		time.Sleep(2 * time.Minute)
		checkCohort(t, h, 1, 0, map[string]int{"used": 1})
	})
}

func TestObservedVersionLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, c := observedHandler(t, 1)
		ctx := t.Context()
		put := func(key string) {
			if !c.SetPrefetched(cache.Item{Key: key, Version: 7, ExpiresAt: time.Now().Add(time.Minute), StaleUntil: time.Now().Add(2 * time.Minute)}, cache.Metrics{}, "other") {
				t.Fatal("store")
			}
		}
		put("a")
		put("a") // new cache version even with the same upstream version
		c.LookupClient(ctx, "a")
		put("a")
		c.Set(ctx, cache.Item{Key: "a"}, cache.Metrics{})
		c.LookupClient(ctx, "a")
		put("a")
		put("b")
		h.invalidateKey(ctx, "b")
		put("c")
		time.Sleep(time.Minute)
		synctest.Wait()
		if _, fresh, err := c.LookupClient(ctx, "c"); err != nil || fresh {
			t.Fatal("expected stale")
		}
		checkCohort(t, h, 6, 0, map[string]int{"unknown": 2, "used": 1, "evicted": 1, "invalidated": 1, "expired": 1})
		h.observations.stop()
	})
}

func TestObservedBoundAndStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, c := observedHandler(t, 4)
		h.observations.limit = 1
		put := func(key string) { c.SetPrefetched(cache.Item{Key: key}, cache.Metrics{}, "other") }
		put("a")
		put("b")
		checkCohort(t, h, 2, 1, map[string]int{"unknown": 1})
		time.Sleep(maxObservationAge)
		synctest.Wait()
		put("c")
		checkCohort(t, h, 3, 1, map[string]int{"unknown": 2})
		h.observations.stop()
		h.observations.stop()
		put("d")
		c.LookupClient(t.Context(), "c")
		time.Sleep(time.Hour)
		checkCohort(t, h, 4, 0, map[string]int{"unknown": 4})
	})
}

func TestObservedInFlight(t *testing.T) {
	for _, scenario := range []string{"purge", "collapsed", "error"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, c := observedHandler(t, 4)
				defer h.observations.stop()
				r := httptest.NewRequest("GET", "/books/42", nil)
				key := BuildCacheKey(r)
				gate := make(chan struct{})
				transport := h.httpClient.Transport
				h.httpClient.Transport = observationTransport(func(req *http.Request) (*http.Response, error) {
					<-gate
					if scenario == "error" {
						return nil, errors.New("upstream failed")
					}
					return transport.RoundTrip(req)
				})
				if scenario == "collapsed" {
					go h.ServeHTTP(httptest.NewRecorder(), r.Clone(t.Context()))
					synctest.Wait()
				}
				h.rememberPrefetchRequest(key, r)
				done := make(chan error, 1)
				go func() { done <- h.Prefetch(context.Background(), key) }()
				synctest.Wait()
				reason := scenario
				if scenario == "purge" {
					if err := h.HandleEvent(t.Context(), events.Event{Type: events.TypeInvalidate, Keys: []string{key}}); err != nil {
						t.Fatal(err)
					}
					reason = "not_stored"
				}
				close(gate)
				err := <-done
				synctest.Wait()
				if (err == nil) != (scenario == "collapsed") {
					t.Fatalf("unexpected result %v", err)
				}
				if scenario == "purge" && c.Size() != 0 {
					t.Fatal("purged store")
				}
				checkCohort(t, h, 0, 0, nil)
				if got := labeledCounter(t, h.MetricsRegistry(), "proxy_prefetch_attempts_total", "reason", reason); got != 1 {
					t.Fatalf("%s = %v", reason, got)
				}
			})
		})
	}
}

func TestObservedQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		pf := prefetcher.NewAsyncPrefetcher(1, 1, time.Minute, func(context.Context, string) error { <-gate; return nil }, nil)
		enqueue := func(key string) string { return pf.TryEnqueue(t.Context(), key, prefetcher.ReasonMarkov) }
		enqueue("a")
		synctest.Wait()
		if enqueue("a") != "queue_duplicate" || enqueue("b") != "" || enqueue("c") != "queue_dropped" {
			t.Error("wrong queue outcome")
		}
		close(gate)
		pf.Stop()
		if pf.Snapshot().Dropped != 1 {
			t.Error("legacy drop count")
		}
	})
}
