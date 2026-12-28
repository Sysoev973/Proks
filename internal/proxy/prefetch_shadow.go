package proxy

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	shadowWindow        = 100
	shadowMinimum       = 20
	shadowMaxPairs      = 256
	shadowTTL           = 15 * time.Minute
	shadowProbeInterval = time.Minute
)

type templatePair struct{ from, to string }

type shadowEvent struct {
	templatePair
	outcome string // empty for an allowed prediction
	at      time.Time
}

type shadowWindowState struct {
	history                              [shadowWindow]string
	next                                 int
	counts                               map[string]int
	lastOutcome, lastEligible, lastProbe time.Time
	reduced                              bool
}

// shadowDecision evaluates an already approved prediction. Use integer
// comparisons so 30% and 60% both stay in the hysteresis band.
func shadowDecision(reduced bool, used, eligible int, probeDue bool) (bool, string) {
	if eligible < shadowMinimum {
		return reduced, "keep"
	}
	if 10*used > 6*eligible && reduced {
		return false, "restore"
	}
	if 10*used < 3*eligible {
		reduced = true
	}
	if !reduced {
		return false, "keep"
	}
	if probeDue {
		return true, "probe"
	}
	return true, "reduce"
}

func (w *shadowWindowState) eligible() int {
	return w.counts["used"] + w.counts["expired"] + w.counts["evicted"]
}

func (w *shadowWindowState) record(outcome string, now time.Time) {
	if old := w.history[w.next]; old != "" {
		w.counts[old]--
	}
	w.history[w.next] = outcome
	w.next = (w.next + 1) % shadowWindow
	w.counts[outcome]++
	w.lastOutcome = now
	switch outcome {
	case "used", "expired", "evicted":
		w.lastEligible = now
	}
}

func (w *shadowWindowState) recommend(now time.Time) string {
	due := now.Sub(w.lastEligible) >= shadowProbeInterval && now.Sub(w.lastProbe) >= shadowProbeInterval
	reduced, action := shadowDecision(w.reduced, w.counts["used"], w.eligible(), due)
	w.reduced = reduced
	if action == "probe" {
		w.lastProbe = now
	}
	return action
}

// One worker owns all windows. Neither cache callbacks nor the prefetch
// executor wait for it. Only explicit adaptive mode publishes a gate.
type shadowController struct {
	gate            *adaptiveGate
	pairs           map[templatePair]*shadowWindowState
	events          chan shadowEvent
	quit, done      chan struct{}
	once            sync.Once
	window          *prometheus.GaugeVec
	ratio           *prometheus.GaugeVec
	recommendations *prometheus.CounterVec
	dropped, full   prometheus.Counter
}

func (h *Handler) EnablePrefetchShadow() {
	if h.observations == nil || len(h.routes) == 0 || h.observations.shadow != nil {
		return
	}
	s := newShadowController(h.MetricsRegistry())
	h.observations.shadow = s
	go s.run()
}

func newShadowController(reg *prometheus.Registry) *shadowController {
	s := &shadowController{
		pairs:  make(map[templatePair]*shadowWindowState),
		events: make(chan shadowEvent, 1024), quit: make(chan struct{}), done: make(chan struct{}),
		window: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "proxy_prefetch_shadow_window", Help: "Completed versions in the current window, including excluded outcomes.",
		}, []string{"from", "to", "outcome"}),
		ratio: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "proxy_prefetch_shadow_use_ratio", Help: "Used / (used + expired + evicted) for the current window.",
		}, []string{"from", "to"}),
		recommendations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "proxy_prefetch_shadow_recommendations_total", Help: "Hypothetical decisions on budget-approved prefetch candidates.",
		}, []string{"from", "to", "action"}),
	}
	drops := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "proxy_prefetch_shadow_dropped_total", Help: "Shadow events lost to bounded resources.",
	}, []string{"reason"})
	s.dropped = drops.WithLabelValues("queue")
	s.full = drops.WithLabelValues("pairs")
	reg.MustRegister(s.window, s.ratio, s.recommendations, drops)
	return s
}

func (s *shadowController) send(from, to, outcome string) {
	if s == nil || from == "" || to == "" || from == "other" || to == "other" {
		return
	}
	select {
	case s.events <- shadowEvent{templatePair{from, to}, outcome, time.Now()}:
	default:
		s.dropped.Inc()
	}
}

func (s *shadowController) run() {
	defer close(s.done)
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case event := <-s.events:
			s.handle(event)
		case now := <-ticker.C:
			s.sweep(now)
		case <-s.quit:
			for n := len(s.events); n > 0; n-- {
				s.handle(<-s.events)
			}
			return
		}
	}
}

func (s *shadowController) stop() {
	s.once.Do(func() { close(s.quit) })
	<-s.done
}

func (s *shadowController) reset(p templatePair) {
	delete(s.pairs, p)
	if s.gate != nil {
		s.gate.clear(p)
	}
	labels := prometheus.Labels{"from": p.from, "to": p.to}
	s.window.DeletePartialMatch(labels)
	s.recommendations.DeletePartialMatch(labels)
	s.ratio.DeleteLabelValues(p.from, p.to)
}

func (s *shadowController) sweep(now time.Time) {
	for p, w := range s.pairs {
		if now.Sub(w.lastOutcome) >= shadowTTL {
			s.reset(p)
		}
	}
}

func (s *shadowController) handle(e shadowEvent) {
	p := e.templatePair
	w := s.pairs[p]
	if w != nil && e.at.Sub(w.lastOutcome) >= shadowTTL {
		s.reset(p)
		w = nil
	}
	if w == nil {
		if len(s.pairs) >= shadowMaxPairs {
			s.full.Inc()
			return
		}
		// Start the TTL even for pairs without completed versions. Later
		// predictions alone must not keep old evidence alive.
		w = &shadowWindowState{counts: make(map[string]int), lastOutcome: e.at}
		s.pairs[p] = w
	}
	if e.outcome == "" {
		s.recommendations.WithLabelValues(p.from, p.to, w.recommend(e.at)).Inc()
		return
	}
	w.record(e.outcome, e.at)
	if s.gate != nil {
		s.gate.publish(p, w)
	}
	for outcome, n := range w.counts {
		s.window.WithLabelValues(p.from, p.to, outcome).Set(float64(n))
	}
	if n := w.eligible(); n > 0 {
		s.ratio.WithLabelValues(p.from, p.to).Set(float64(w.counts["used"]) / float64(n))
	} else {
		s.ratio.DeleteLabelValues(p.from, p.to)
	}
}
