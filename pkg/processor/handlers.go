package processor

import (
	"sort"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
)

func (app *App) LocalMetricProcessor() {
	for {
		m := <-app.LocalMetric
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
		switch {
		case m.Operation == "inc":
			app.ProcessCounter(sIndex, lv, labels, m)
		case m.Operation == "set":
			app.ProcessGauge(sIndex, lv, labels, m)
		case m.Operation == "obs":
			app.ProcessHistogram(sIndex, lv, labels, m)

		default:
			log.Warnf("Unknown metric format")
		}
		app.processedMetrics.WithLabelValues(m.Operation).Inc()
		app.CleanUpStaledMetrics()
	}
}

func (app *App) ProcessCounter(sIndex string, lv LabelKV, labels []string, m metric.Metric) {
	var err error
	if app.MetricRegistry.Counter[sIndex] == nil {
		log.Printf("Init new counter metric %v %v", m.Name, labels)
		app.MetricRegistry.Counter[sIndex] = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: m.Name,
				Help: m.Help,
			}, labels)
		if err = prometheus.Register(app.MetricRegistry.Counter[sIndex]); err != nil {
			log.Errorf("Counter metric %v %v is already registered, %v", m.Name, m.Labels, err)
		} else {
			app.MetricRegistry.Counter[sIndex].With(m.Labels).Add(m.Value)
			app.MetricRegistry.AddDeadline(&MetricTTL{
				Name:    m.Name,
				Type:    "inc",
				LabelKV: lv,
				Time:    time.Now().Add(metricTTL),
			})
		}
	} else {
		log.Debugf("Increment existing counter metric %v %v", m.Name, labels)
		app.MetricRegistry.Counter[sIndex].With(m.Labels).Add(m.Value)
		app.MetricRegistry.AddDeadline(&MetricTTL{
			Name:    m.Name,
			Type:    "inc",
			LabelKV: lv,
			Time:    time.Now().Add(metricTTL),
		})
	}
}

func (app *App) ProcessGauge(sIndex string, lv LabelKV, labels []string, m metric.Metric) {
	var err error
	if app.MetricRegistry.Gauge[sIndex] == nil {
		log.Printf("Init new gauge metric %v %v", m.Name, labels)
		app.MetricRegistry.Gauge[sIndex] = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: m.Name,
				Help: m.Help,
			}, labels)
		if err = prometheus.Register(app.MetricRegistry.Gauge[sIndex]); err != nil {
			log.Errorf("Gauge metric %v %v is already registered, %v", m.Name, m.Labels, err)
		} else {
			app.MetricRegistry.Gauge[sIndex].With(m.Labels).Set(m.Value)
			app.MetricRegistry.AddDeadline(&MetricTTL{
				Name:    m.Name,
				Type:    "set",
				LabelKV: lv,
				Time:    time.Now().Add(metricTTL),
			})
		}
	} else {
		log.Debugf("Set existing gauge metric %v %v", m.Name, labels)
		app.MetricRegistry.Gauge[sIndex].With(m.Labels).Set(m.Value)
		app.MetricRegistry.AddDeadline(&MetricTTL{
			Name:    m.Name,
			Type:    "set",
			LabelKV: lv,
			Time:    time.Now().Add(metricTTL),
		})
	}
}

func (app *App) ProcessHistogram(sIndex string, lv LabelKV, labels []string, m metric.Metric) {
	var err error
	if app.MetricRegistry.Histogram[sIndex] == nil {
		log.Printf("Init new histogram metric %v %v", m.Name, labels)
		width := m.Width
		if width == 0 {
			width = HistogramBucketWidth
		}
		count := m.Buckets
		if count == 0 {
			count = HistogramBucketCount
		}

		var buckets []float64
		switch {
		case m.Min > 0 && m.Max > 0:
			buckets = prometheus.ExponentialBucketsRange(m.Min, m.Max, count)
			log.Debugf("Min max buckets")
		case m.Factor > 0:
			buckets = prometheus.ExponentialBuckets(0.1, m.Factor, count)
			log.Debugf("Factor")
		case len(m.CustomBuckets) > 0:
			buckets = m.CustomBuckets
			log.Debugf("Custom buckets")
		default:
			buckets = prometheus.LinearBuckets(m.Start, width, count)
			log.Debugf("Default")
		}

		app.MetricRegistry.Histogram[sIndex] = prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    m.Name,
				Help:    m.Help,
				Buckets: buckets,
			}, labels)
		if err = prometheus.Register(app.MetricRegistry.Histogram[sIndex]); err != nil {
			log.Errorf("Histogram metric %v %v is already registered, %v", m.Name, m.Labels, err)
		} else {
			app.MetricRegistry.Histogram[sIndex].With(m.Labels).Observe(m.Value)
			app.MetricRegistry.AddDeadline(&MetricTTL{
				Name:    m.Name,
				Type:    "obs",
				LabelKV: lv,
				Time:    time.Now().Add(metricTTL),
			})
		}
	} else {
		log.Debugf("Observe existing metric %v %v", m.Name, labels)
		app.MetricRegistry.Histogram[sIndex].With(m.Labels).Observe(m.Value)
		app.MetricRegistry.AddDeadline(&MetricTTL{
			Name:    m.Name,
			Type:    "obs",
			LabelKV: lv,
			Time:    time.Now().Add(metricTTL),
		})
	}
}
