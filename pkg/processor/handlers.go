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

func (app *App) LocalMetricProcessor() {
	for {
		var m metric.Metric
		select {
		case <-app.stop:
			return
		case m = <-app.LocalMetric:
		}
		app.processMetric(m)
	}
}

// processMetric applies one metric event. A panic caused by hostile or
// malformed input is contained so that it cannot take the sidecar down.
func (app *App) processMetric(m metric.Metric) {
	defer func() {
		if r := recover(); r != nil {
			log.Errorf("Dropping metric %v: %v", m.Name, r)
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
	opLabel := m.Operation
	switch m.Operation {
	case "inc":
		app.ProcessCounter(sIndex, lv, labels, m)
	case "set":
		app.ProcessGauge(sIndex, lv, labels, m)
	case "obs":
		app.ProcessHistogram(sIndex, lv, labels, m)
	default:
		log.Warnf("Unknown metric format")
		// Do not let clients create unbounded label values.
		opLabel = "unknown"
	}
	app.processedMetrics.WithLabelValues(opLabel).Inc()
	app.CleanUpStaledMetrics()
}

func (app *App) addDeadline(typ, name string, lv LabelKV) {
	app.MetricRegistry.AddDeadline(&MetricTTL{
		Name:    name,
		Type:    typ,
		LabelKV: lv,
		Time:    time.Now().Add(metricTTL),
	})
}

func (app *App) ProcessCounter(sIndex string, lv LabelKV, labels []string, m metric.Metric) {
	if m.Value < 0 || math.IsNaN(m.Value) {
		log.Warnf("Counter metric %v %v ignored: value %v is not a valid increment", m.Name, m.Labels, m.Value)
		return
	}
	vec := app.MetricRegistry.Counter[sIndex]
	if vec == nil {
		log.Printf("Init new counter metric %v %v", m.Name, labels)
		vec = prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: m.Name,
			Help: m.Help,
		}, labels)
		app.MetricRegistry.Counter[sIndex] = vec
		if err := app.registerer().Register(vec); err != nil {
			log.Errorf("Counter metric %v %v is already registered, %v", m.Name, m.Labels, err)
			return
		}
	} else {
		log.Debugf("Increment existing counter metric %v %v", m.Name, labels)
	}
	vec.With(m.Labels).Add(m.Value)
	app.addDeadline("inc", m.Name, lv)
}

func (app *App) ProcessGauge(sIndex string, lv LabelKV, labels []string, m metric.Metric) {
	vec := app.MetricRegistry.Gauge[sIndex]
	if vec == nil {
		log.Printf("Init new gauge metric %v %v", m.Name, labels)
		vec = prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: m.Name,
			Help: m.Help,
		}, labels)
		app.MetricRegistry.Gauge[sIndex] = vec
		if err := app.registerer().Register(vec); err != nil {
			log.Errorf("Gauge metric %v %v is already registered, %v", m.Name, m.Labels, err)
			return
		}
	} else {
		log.Debugf("Set existing gauge metric %v %v", m.Name, labels)
	}
	vec.With(m.Labels).Set(m.Value)
	app.addDeadline("set", m.Name, lv)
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

func (app *App) ProcessHistogram(sIndex string, lv LabelKV, labels []string, m metric.Metric) {
	vec := app.MetricRegistry.Histogram[sIndex]
	if vec == nil {
		log.Printf("Init new histogram metric %v %v", m.Name, labels)
		buckets, err := buildBuckets(m)
		if err != nil {
			log.Errorf("Histogram metric %v %v dropped: %v", m.Name, m.Labels, err)
			return
		}
		vec = prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    m.Name,
			Help:    m.Help,
			Buckets: buckets,
		}, labels)
		app.MetricRegistry.Histogram[sIndex] = vec
		if err = app.registerer().Register(vec); err != nil {
			log.Errorf("Histogram metric %v %v is already registered, %v", m.Name, m.Labels, err)
			return
		}
	} else {
		log.Debugf("Observe existing metric %v %v", m.Name, labels)
	}
	vec.With(m.Labels).Observe(m.Value)
	app.addDeadline("obs", m.Name, lv)
}
