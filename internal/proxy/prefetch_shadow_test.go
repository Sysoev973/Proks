package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"proks/internal/predictor"
	"proks/internal/prefetcher"

	"github.com/prometheus/client_golang/prometheus"
)

func TestShadowDecision(t *testing.T) {
	for _, tc := range []struct {
		name           string
		reduced        bool
		used, eligible int
		due, want      bool
		action         string
	}{
		{"empty", false, 0, 0, false, false, "keep"},
		{"insufficient", true, 19, 19, true, true, "keep"},
		{"below", false, 5, 20, false, true, "reduce"},
		{"lower", false, 6, 20, false, false, "keep"},
		{"lower reduced", true, 6, 20, false, true, "reduce"},
		{"upper", true, 12, 20, false, true, "reduce"},
		{"upper normal", false, 12, 20, false, false, "keep"},
		{"above", true, 13, 20, false, false, "restore"},
		{"probe", true, 0, 20, true, true, "probe"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if state, action := shadowDecision(tc.reduced, tc.used, tc.eligible, tc.due); state != tc.want || action != tc.action {
				t.Fatalf("got %t %s", state, action)
			}
		})
	}
	reduced := false
	for _, step := range []struct {
		used int
		want bool
	}{{31, false}, {29, true}, {31, true}, {59, true}, {61, false}, {59, false}} {
		reduced, _ = shadowDecision(reduced, step.used, 100, false)
		if reduced != step.want {
			t.Fatalf("oscillation at %d", step.used)
		}
	}
}

func TestShadowWindowAndForgetting(t *testing.T) {
	reg := prometheus.NewRegistry()
	s := newShadowController(reg)
	now := time.Now()
	p := templatePair{"/books/{id}", "/books/{id}/authors"}
	event := func(outcome string) { s.handle(shadowEvent{p, outcome, now}) }
	for range 19 {
		event("expired")
	}
	event("invalidated")
	event("unknown")
	event("")
	w := s.pairs[p]
	if w.eligible() != 19 || w.reduced || w.counts["invalidated"] != 1 || w.counts["unknown"] != 1 {
		t.Fatal("excluded observations affected decision")
	}
	event("evicted")
	event("")
	if !w.reduced {
		t.Fatal("expected reduced state")
	}
	now = now.Add(shadowProbeInterval)
	event("")
	event("")
	if got := labeledCounter(t, reg, "proxy_prefetch_shadow_recommendations_total", "action", "probe"); got != 1 {
		t.Fatalf("probes=%v", got)
	}
	for range 100 {
		event("used")
	}
	event("")
	if w.reduced || w.eligible() != 100 || w.counts["used"] != 100 || w.counts["invalidated"] != 0 {
		t.Fatal("window did not rotate")
	}
	if got := labeledCounter(t, reg, "proxy_prefetch_shadow_recommendations_total", "action", "restore"); got != 1 {
		t.Fatalf("restore=%v", got)
	}
	now = now.Add(shadowTTL)
	event("")
	if s.pairs[p] == w || s.pairs[p].eligible() != 0 {
		t.Fatal("stale state reused")
	}
	s.sweep(now.Add(shadowTTL))
	if len(s.pairs) != 0 || counterValue(t, reg, "proxy_prefetch_shadow_recommendations_total") != 0 {
		t.Fatal("metrics not reset")
	}
}

func TestShadowBoundsAndFallback(t *testing.T) {
	reg := prometheus.NewRegistry()
	s := newShadowController(reg)
	for _, p := range []templatePair{{"other", "/a"}, {"/a", "other"}, {"", "/a"}} {
		s.send(p.from, p.to, "used")
	}
	if len(s.events) != 0 {
		t.Fatal("unmatched route was observed")
	}
	for range cap(s.events) + 1 {
		s.send("/a", "/b", "expired")
	}
	if got := labeledCounter(t, reg, "proxy_prefetch_shadow_dropped_total", "reason", "queue"); got != 1 {
		t.Fatal(got)
	}
	for i := range shadowMaxPairs + 1 {
		s.handle(shadowEvent{templatePair{fmt.Sprint(i), "/b"}, "used", time.Now()})
	}
	if len(s.pairs) != shadowMaxPairs || labeledCounter(t, reg, "proxy_prefetch_shadow_dropped_total", "reason", "pairs") != 1 {
		t.Fatal("pair bound")
	}
	h, err := NewHandler(nil, predictor.NewMarkov(), noopPrefetcher{}, "http://local")
	if err != nil {
		t.Fatal(err)
	}
	h.EnablePrefetchShadow()
	defer h.EnablePrefetchMetrics()()
	h.EnablePrefetchShadow()
	if h.observations.shadow != nil {
		t.Fatal("enabled without routes")
	}
}

// Run identical template predictions through the real queue, limiter, store
// and cache expiry. Even a reduce or probe recommendation must not affect I/O.
func TestShadowExecutorParity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := func(enabled bool) []string {
			h, _ := observedHandler(t, 64)
			var err error
			h.routes, err = compileRoutes(libraryRoutes)
			if err != nil {
				t.Fatal(err)
			}
			h.routePredictor = predictor.NewMarkov()
			h.routePredictor.Update("/books/{id}", "/books/{id}/authors")
			if enabled {
				h.EnablePrefetchShadow()
			}
			defer h.observations.stop()
			var calls []string
			transport := h.httpClient.Transport
			h.httpClient.Transport = observationTransport(func(r *http.Request) (*http.Response, error) {
				calls = append(calls, r.URL.Path)
				return transport.RoundTrip(r)
			})
			pf := prefetcher.NewAsyncPrefetcher(1, 8, time.Second, h.Prefetch, nil)
			h.prefetcher = pf
			defer pf.Stop()
			h.SetPrefetchBudget(1)
			for i := range 23 {
				path := fmt.Sprintf("/books/%d", i)
				h.maybePrefetchForRequest(context.Background(), httptest.NewRequest("GET", path, nil), path)
				synctest.Wait()
				if i == 21 {
					// A second candidate in the same second cannot consume another token.
					h.maybePrefetchForRequest(context.Background(), httptest.NewRequest("GET", "/books/999", nil), "/books/999")
					synctest.Wait()
				}
				time.Sleep(time.Minute)
				synctest.Wait()
				if i == 20 {
					time.Sleep(shadowProbeInterval)
				}
			}
			if enabled {
				reg := h.MetricsRegistry()
				for action, want := range map[string]float64{"keep": 20, "reduce": 2, "probe": 1} {
					if got := labeledCounter(t, reg, "proxy_prefetch_shadow_recommendations_total", "action", action); got != want {
						t.Fatalf("%s=%v want %v", action, got, want)
					}
				}
				p := templatePair{"/books/{id}", "/books/{id}/authors"}
				if w := h.observations.shadow.pairs[p]; w == nil || w.counts["expired"] != 23 {
					t.Fatal("outcomes missing from template pair")
				}
			}
			return calls
		}
		a, b := run(false), run(true)
		if len(a) != 23 || !slices.Equal(a, b) {
			t.Fatalf("executor calls differ: %v / %v", a, b)
		}
	})
}
