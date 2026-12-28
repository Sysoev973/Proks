package proxy

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const probeEvery = 20

// Only the observation worker writes the set of reduced pairs. The request
// path reads a published state and shares a probe sequence across workers.
type adaptiveGate struct {
	reduced                                              sync.Map // templatePair -> *suppression
	policy, cached, polluted, budget, paused, suppressed prometheus.Counter
	probes, reductions, restores                         prometheus.Counter
}

type suppression struct {
	candidates atomic.Uint64
	until      atomic.Int64
}

func newAdaptiveGate(reg *prometheus.Registry) *adaptiveGate {
	refusals := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "proxy_prefetch_refused_total", Help: "Adaptive mode prefetch refusals before enqueue or at the worker budget check.",
	}, []string{"reason"})
	decisions := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "proxy_prefetch_adaptive_total", Help: "Adaptive state transitions and probe candidates admitted to ordinary prefetch checks.",
	}, []string{"action"})
	reg.MustRegister(refusals, decisions)
	return &adaptiveGate{
		policy: refusals.WithLabelValues("policy"), cached: refusals.WithLabelValues("cached"),
		polluted: refusals.WithLabelValues("pollution"), budget: refusals.WithLabelValues("budget"),
		paused: refusals.WithLabelValues("pause"), suppressed: refusals.WithLabelValues("low_use"),
		probes: decisions.WithLabelValues("probe"), reductions: decisions.WithLabelValues("reduce"),
		restores: decisions.WithLabelValues("restore"),
	}
}

// EnableAdaptivePrefetch is called after enabling A1 and before serving.
func (h *Handler) EnableAdaptivePrefetch() {
	if h.observations == nil || len(h.routes) == 0 || h.observations.shadow != nil {
		return
	}
	s := newShadowController(h.MetricsRegistry())
	h.adaptive = newAdaptiveGate(h.MetricsRegistry())
	s.gate = h.adaptive
	h.observations.shadow = s
	go s.run()
}

func (g *adaptiveGate) publish(p templatePair, w *shadowWindowState) {
	_, action := shadowDecision(w.reduced, w.counts["used"], w.eligible(), false)
	w.reduced = action == "reduce"
	if !w.reduced {
		g.clear(p)
		return
	}
	until := w.lastOutcome.Add(shadowTTL).UnixNano()
	if old, ok := g.reduced.Load(p); ok {
		old.(*suppression).until.Store(until)
		return
	}
	state := &suppression{}
	state.until.Store(until)
	g.reduced.Store(p, state)
	g.reductions.Inc()
}

func (g *adaptiveGate) clear(p templatePair) {
	if _, ok := g.reduced.LoadAndDelete(p); ok {
		g.restores.Inc()
	}
}

func (g *adaptiveGate) allow(p templatePair, now time.Time) bool {
	raw, ok := g.reduced.Load(p)
	if !ok {
		return true
	}
	state := raw.(*suppression)
	if now.UnixNano() >= state.until.Load() {
		return true
	}
	if state.candidates.Add(1)%probeEvery == 0 {
		g.probes.Inc()
		return true
	}
	g.suppressed.Inc()
	return false
}
