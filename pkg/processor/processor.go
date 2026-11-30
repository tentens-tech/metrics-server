package processor

import (
	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"
	"github.com/tentens-tech/metrics-server/pkg/metric"
	"github.com/tentens-tech/metrics-server/pkg/pusher"
	"time"
)

const (
	UDS                  = "./metric-server.sock"
	MetricPort           = ":9099"
	ListenerBuffer       = 65565
	HistogramBucketWidth = 10
	HistogramBucketCount = 20
	StaledMetricsBuffer  = 5000
)

type App struct {
	RawData          chan RawDataMessage
	MetricBuffer     chan MetricBufferMessage
	LocalMetric      chan metric.Metric
	MetricRegistry   MetricRegistry
	processedMetrics *prometheus.CounterVec
	deletedMetrics   *prometheus.CounterVec
	staledStorage    *prometheus.GaugeVec
	staledDuration   *prometheus.HistogramVec

	pusher *pusher.VmagentPusher
}

var runningApp *App

type RawDataMessage struct {
	Data   string
	Remote string
}

type MetricBufferMessage struct {
	Data   string
	Remote string
}

func (app *App) InitMetrics() {
	var err error
	app.processedMetrics = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "metrics_server_processed_metrics_total",
	}, []string{"type"})
	err = prometheus.Register(app.processedMetrics)
	if err != nil {
		log.Warnf("%v", err)
	}

	app.deletedMetrics = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "metrics_server_deleted_metrics_total",
	}, []string{"type"})
	err = prometheus.Register(app.deletedMetrics)
	if err != nil {
		log.Warnf("%v", err)
	}

	app.staledStorage = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "metrics_server_staled_storage_length",
	}, []string{})
	err = prometheus.Register(app.staledStorage)
	if err != nil {
		log.Warnf("%v", err)
	}

	app.staledDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "metrics_server_staled_clean_up_duration_seconds",
		Buckets: prometheus.ExponentialBuckets(0.1, 10.0, 15),
	}, []string{})
	err = prometheus.Register(app.staledDuration)
	if err != nil {
		log.Warnf("%v", err)
	}
}

func StartApp() {
	InitFlags()
	if pyroscopeUrl != "" {
		Pyroscope()
	}
	app := App{}
	runningApp = &app
	app.RawData = make(chan RawDataMessage, 512)
	app.MetricBuffer = make(chan MetricBufferMessage, 1)
	app.LocalMetric = make(chan metric.Metric, 0)
	lock := make(chan struct{}, 0)
	app.MetricRegistry.Counter = make(map[string]*prometheus.CounterVec, 100)
	app.MetricRegistry.Gauge = make(map[string]*prometheus.GaugeVec, 100)
	app.MetricRegistry.Histogram = make(map[string]*prometheus.HistogramVec, 100)
	if metricCleanUp {
		app.MetricRegistry.Deadline = make(map[string]*MetricTTL, StaledMetricsBuffer)
		app.MetricRegistry.CleanUpPeriod = time.NewTicker(metricTTL + (metricTTL / 100 * 1))
	}

	app.InitMetrics()

	if pushMode {
		if vmagentURL != "" {
			app.pusher = pusher.NewVmagentPusher(vmagentURL, vmagentPushInterval, vmagentPushTimeout, prometheus.DefaultGatherer)
			for _, c := range app.pusher.Collectors() {
				if err := prometheus.DefaultRegisterer.Register(c); err != nil {
					log.Warnf("register pusher collector: %v", err)
				}
			}
			go app.pusher.Run()
			log.Printf("Push-mode enabled: exporting to %s every %s", vmagentURL, vmagentPushInterval)
		} else {
			log.Warnf("Push-mode enabled but -vmagent-url is empty; Prometheus metrics will not be exported")
		}
	} else {
		go app.MetricServer()
	}

	go app.SignalHandler()
	go app.RawDataParser()
	go app.MetricParser()
	go app.LocalMetricProcessor()
	go app.CollectorUDSServerPool()
	go app.CollectorUDSServer()

	ready = true
	lock <- struct{}{}
}
