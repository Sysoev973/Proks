package proxy

import (
	"context"
	"sync"
	"time"

	"proks/internal/cache"

	"github.com/prometheus/client_golang/prometheus"
)

func (h *Handler) lookupClient(ctx context.Context, key string) (cache.Item, bool, error) {
	if c, ok := h.cache.(*cache.InMemoryCache); ok && h.observations != nil {
		return c.LookupClient(ctx, key)
	}
	return h.cache.Lookup(ctx, key)
}

const (
	maxPending        = 4096
	maxObservationAge = 5 * time.Minute
	maxObservedRoutes = 64
)

type observation struct {
	source   string
	route    string
	deadline time.Time
	timeout  string
	timer    *time.Timer
}

// No key or response is retained. A fresh token is allocated for every
// admitted write, even if the upstream version and key are unchanged.
type prefetchMetrics struct {
	shadow   *shadowController
	mu       sync.Mutex
	next     uint64
	stopped  bool
	limit    int
	pending  map[uint64]observation
	stored   *prometheus.CounterVec
	outcomes *prometheus.CounterVec
	waiting  *prometheus.GaugeVec
	attempts *prometheus.CounterVec
}

func newPrefetchMetrics(reg *prometheus.Registry, limit int) *prefetchMetrics {
	m := &prefetchMetrics{
		limit: limit, pending: make(map[uint64]observation),
		stored: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "proxy_prefetch_observations_total", Help: "Admitted versions produced by prefetch leaders.",
		}, []string{"route"}),
		outcomes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "proxy_prefetch_outcomes_total", Help: "Final outcome of each observed version.",
		}, []string{"route", "outcome"}),
		waiting: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "proxy_prefetch_pending", Help: "Observed versions awaiting first fresh client read.",
		}, []string{"route"}),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "proxy_prefetch_attempts_total", Help: "Prefetch attempts outside the stored version cohort.",
		}, []string{"route", "reason"}),
	}
	reg.MustRegister(m.stored, m.outcomes, m.waiting, m.attempts)
	return m
}

// EnablePrefetchMetrics must be called once, before serving. Stop after draining workers.
func (h *Handler) EnablePrefetchMetrics() func() {
	m := newPrefetchMetrics(h.MetricsRegistry(), maxPending)
	h.observations = m
	if c, ok := h.cache.(*cache.InMemoryCache); ok {
		c.SetPrefetchObserver(m)
	}
	return m.stop
}

func (h *Handler) observationRoute(path string) string {
	// Only configured templates can become labels. Never use a request path as fallback.
	routes := h.routes[:min(len(h.routes), maxObservedRoutes)]
	if match, _, ok := routes.template(path); ok {
		return match
	}
	return "other"
}

func (m *prefetchMetrics) Stored(source, route string, expires time.Time) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stored.WithLabelValues(route).Inc()
	if m.stopped || len(m.pending) >= m.limit {
		m.outcomes.WithLabelValues(route, "unknown").Inc()
		m.shadow.send(source, route, "unknown")
		return 0
	}
	m.next++
	id := m.next
	o := observation{source: source, route: route, deadline: time.Now().Add(maxObservationAge), timeout: "unknown"}
	if !expires.IsZero() && !expires.After(o.deadline) {
		o.deadline, o.timeout = expires, "expired"
	}
	o.timer = time.AfterFunc(time.Until(o.deadline), func() { m.Finish(id, "unknown") })
	m.pending[id] = o
	m.waiting.WithLabelValues(route).Inc()
	return id
}

func (m *prefetchMetrics) Finish(id uint64, outcome string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.finishLocked(id, outcome)
}

func (m *prefetchMetrics) finishLocked(id uint64, outcome string) {
	o, ok := m.pending[id]
	if !ok {
		return
	}
	delete(m.pending, id)
	o.timer.Stop()
	// An event can race a delayed timer. Freshness ends at the deadline, not
	// when the timer goroutine happens to run.
	if !time.Now().Before(o.deadline) {
		outcome = o.timeout
	}
	m.waiting.WithLabelValues(o.route).Dec()
	m.outcomes.WithLabelValues(o.route, outcome).Inc()
	m.shadow.send(o.source, o.route, outcome)
}

func (m *prefetchMetrics) stop() {
	m.mu.Lock()
	m.stopped = true
	for id := range m.pending {
		m.finishLocked(id, "unknown")
	}
	m.mu.Unlock()
	if m.shadow != nil {
		m.shadow.stop()
	}
}
