package processor

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
)

// LocalMetricProcessor applies metric events to the registry until Close, or
// until LocalMetric is closed by the shutdown drain. It is the only goroutine
// that touches MetricRegistry, so the TTL clean-up runs here as well, on its
// own ticker, also when no events arrive.
func (app *App) LocalMetricProcessor() {
	var cleanUp <-chan time.Time
	if metricCleanUp && app.MetricRegistry.CleanUpPeriod != nil {
		cleanUp = app.MetricRegistry.CleanUpPeriod.C
	}
	for {
		select {
		case <-app.stop:
			return
		case m, ok := <-app.LocalMetric:
			if !ok {
				return
			}
			app.processMetric(m)
		case <-cleanUp:
			app.CleanUpStaledMetrics()
		}
	}
}

// processMetric applies one metric event. A panic caused by hostile or
// malformed input is contained so that it cannot take the sidecar down.
func (app *App) processMetric(m metric.Metric) {
	defer func() {
		if r := recover(); r != nil {
			app.drop(DropPanic, log.ErrorLevel, "Dropping metric %v: %v", m.Name, r)
		}
	}()

	labels := make([]string, 0, len(m.Labels))
	for l := range m.Labels {
		labels = append(labels, l)
	}
	sort.Strings(labels)
	var lv LabelKV
	for _, l := range labels {
		lv = append(lv, l, m.Labels[l])
	}

	sIndex := lv.ToLI(m.Name)
	log.Debugf("[STORAGE INDEX]: %v\n", sIndex)
	var applied bool
	switch m.Operation {
	case "inc":
		applied = app.ProcessCounter(sIndex, lv, labels, m)
	case "set":
		applied = app.ProcessGauge(sIndex, lv, labels, m)
	case "obs":
		applied = app.ProcessHistogram(sIndex, lv, labels, m)
	default:
		app.drop(DropUnknownOp, log.WarnLevel, "Unknown metric format: dropping %v with op %q", m.Name, m.Operation)
	}
	// Dropped events are counted in metrics_server_events_dropped_total only,
	// so the type label only takes the three known operations.
	if applied {
		app.processedMetrics.WithLabelValues(m.Operation).Inc()
	}
}

func (app *App) addDeadline(typ, name string, lv LabelKV) {
	app.MetricRegistry.AddDeadline(&MetricTTL{
		Name:    name,
		Type:    typ,
		LabelKV: lv,
		Time:    time.Now().Add(metricTTL),
	})
}

// registerVec registers a new metric vector and returns the collector to use:
// vec itself, or an identical collector that is already registered (same
// name, help, label keys) when it has the type of vec. On any other error,
// e.g. the name is taken with other label keys, the event is dropped and
// counted, and nothing is stored, so the next event tries again.
func registerVec[V prometheus.Collector](app *App, kind string, vec V, m metric.Metric, labels []string) (V, bool) {
	err := app.registerer().Register(vec)
	if err == nil {
		return vec, true
	}
	var are prometheus.AlreadyRegisteredError
	if errors.As(err, &are) {
		if existing, ok := are.ExistingCollector.(V); ok {
			return existing, true
		}
	}
	app.drop(DropRegistrationConflict, log.ErrorLevel,
		"Dropping %s metric %v with label keys %v: cannot register it: %v", kind, m.Name, labels, err)
	var zero V
	return zero, false
}

// ProcessCounter applies m and reports whether it was applied; a dropped event
// returns false.
func (app *App) ProcessCounter(sIndex string, lv LabelKV, labels []string, m metric.Metric) bool {
	if m.Value < 0 || math.IsNaN(m.Value) {
		app.drop(DropInvalidValue, log.WarnLevel, "Counter metric %v %v ignored: value %v is not a valid increment", m.Name, m.Labels, m.Value)
		return false
	}
	vec := app.MetricRegistry.Counter[sIndex]
	if vec == nil {
		log.Printf("Init new counter metric %v %v", m.Name, labels)
		var ok bool
		vec, ok = registerVec(app, "counter", prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: m.Name,
			Help: m.Help,
		}, labels), m, labels)
		if !ok {
			return false
		}
		app.MetricRegistry.Counter[sIndex] = vec
	} else {
		log.Debugf("Increment existing counter metric %v %v", m.Name, labels)
	}
	vec.With(m.Labels).Add(m.Value)
	app.addDeadline("inc", m.Name, lv)
	return true
}

// ProcessGauge applies m and reports whether it was applied; a dropped event
// returns false.
func (app *App) ProcessGauge(sIndex string, lv LabelKV, labels []string, m metric.Metric) bool {
	vec := app.MetricRegistry.Gauge[sIndex]
	if vec == nil {
		log.Printf("Init new gauge metric %v %v", m.Name, labels)
		var ok bool
		vec, ok = registerVec(app, "gauge", prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: m.Name,
			Help: m.Help,
		}, labels), m, labels)
		if !ok {
			return false
		}
		app.MetricRegistry.Gauge[sIndex] = vec
	} else {
		log.Debugf("Set existing gauge metric %v %v", m.Name, labels)
	}
	vec.With(m.Labels).Set(m.Value)
	app.addDeadline("set", m.Name, lv)
	return true
}

// buildBuckets derives histogram buckets from the optional bucket fields of m.
// Precedence: exponential range (min+max), exponential factor, custom list,
// linear (default).
func buildBuckets(m metric.Metric) ([]float64, error) {
	width := m.Width
	if width == 0 {
		width = HistogramBucketWidth
	}
	count := m.Buckets
	if count == 0 {
		count = HistogramBucketCount
	}
	// Only the fields of the selected branch are validated; the others are
	// ignored, as they always were.
	checkCount := func() error {
		if count < 0 || count > MaxHistogramBuckets {
			return fmt.Errorf("buckets must be between 1 and %d, got %d", MaxHistogramBuckets, count)
		}
		return nil
	}

	var buckets []float64
	switch {
	case m.Min > 0 && m.Max > 0:
		if err := checkCount(); err != nil {
			return nil, err
		}
		if m.Max <= m.Min || count < 2 {
			return nil, errors.New("bucket_max must be greater than bucket_min and buckets at least 2")
		}
		buckets = prometheus.ExponentialBucketsRange(m.Min, m.Max, count)
		log.Debugf("Min max buckets")
	case m.Factor > 0:
		if err := checkCount(); err != nil {
			return nil, err
		}
		if m.Factor <= 1 {
			return nil, errors.New("bucket_factor must be greater than 1")
		}
		buckets = prometheus.ExponentialBuckets(0.1, m.Factor, count)
		log.Debugf("Factor")
	case len(m.CustomBuckets) > 0:
		if len(m.CustomBuckets) > MaxHistogramBuckets {
			return nil, fmt.Errorf("bucket_custom has %d entries, max %d", len(m.CustomBuckets), MaxHistogramBuckets)
		}
		buckets = m.CustomBuckets
		log.Debugf("Custom buckets")
	default:
		if err := checkCount(); err != nil {
			return nil, err
		}
		buckets = prometheus.LinearBuckets(m.Start, width, count)
		log.Debugf("Default")
	}

	for i, b := range buckets {
		if math.IsNaN(b) || (i > 0 && b <= buckets[i-1]) {
			return nil, errors.New("bucket boundaries must be strictly increasing numbers")
		}
	}
	return buckets, nil
}

// ProcessHistogram applies m and reports whether it was applied; a dropped event
// returns false.
func (app *App) ProcessHistogram(sIndex string, lv LabelKV, labels []string, m metric.Metric) bool {
	vec := app.MetricRegistry.Histogram[sIndex]
	if vec == nil {
		log.Printf("Init new histogram metric %v %v", m.Name, labels)
		buckets, err := buildBuckets(m)
		if err != nil {
			app.drop(DropInvalidBuckets, log.ErrorLevel, "Histogram metric %v %v dropped: %v", m.Name, m.Labels, err)
			return false
		}
		var ok bool
		vec, ok = registerVec(app, "histogram", prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    m.Name,
			Help:    m.Help,
			Buckets: buckets,
		}, labels), m, labels)
		if !ok {
			return false
		}
		app.MetricRegistry.Histogram[sIndex] = vec
	} else {
		log.Debugf("Observe existing metric %v %v", m.Name, labels)
	}
	vec.With(m.Labels).Observe(m.Value)
	app.addDeadline("obs", m.Name, lv)
	return true
}
