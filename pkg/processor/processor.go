package processor

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
	"github.com/tentens-tech/metrics-server/pkg/pusher"
)

const (
	UDS                  = "./metric-server.sock"
	MetricPort           = ":9099"
	ListenerBuffer       = 65565
	HistogramBucketWidth = 10
	HistogramBucketCount = 20
	StaledMetricsBuffer  = 5000

	// MaxPayloadSize bounds the amount of unterminated data buffered per
	// connection while waiting for a complete JSON object. Together with // MaxConnections it caps the reassembly memory at 64 MiB.
	MaxPayloadSize = 64 << 10
	// MaxHistogramBuckets bounds the bucket count a client may request.
	MaxHistogramBuckets = 1000
	// MaxConnections bounds the number of simultaneously served UDS clients.
	MaxConnections = 1024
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

	// Registerer and Gatherer select the Prometheus registry used for both
	// application and self metrics. They default to the process-wide default
	// registry when nil.
	Registerer prometheus.Registerer
	Gatherer   prometheus.Gatherer

	pusher *pusher.VmagentPusher

	// lifecycle
	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
	connSeq  atomic.Uint64
	mu       sync.Mutex
	closers  map[any]func()
	httpSrv  *http.Server
}

var runningApp atomic.Pointer[App]

type RawDataMessage struct {
	Data   string
	Remote string
	// Closed marks the end of the stream identified by Remote; any buffered
	// partial data for it is discarded.
	Closed bool
}

type MetricBufferMessage struct {
	Data   string
	Remote string
}

// SetRegistry makes the app register and gather from reg instead of the
// default registry.
func (app *App) SetRegistry(reg *prometheus.Registry) {
	app.Registerer = reg
	app.Gatherer = reg
}

func (app *App) registerer() prometheus.Registerer {
	if app.Registerer != nil {
		return app.Registerer
	}
	return prometheus.DefaultRegisterer
}

func (app *App) gatherer() prometheus.Gatherer {
	if app.Gatherer != nil {
		return app.Gatherer
	}
	return prometheus.DefaultGatherer
}

// register registers c, returning the already registered collector when an
// identical one exists so that repeated initialisation shares state.
func (app *App) register(c prometheus.Collector) prometheus.Collector {
	if err := app.registerer().Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			return are.ExistingCollector
		}
		log.Warnf("%v", err)
	}
	return c
}

func (app *App) InitMetrics() {
	if c, ok := app.register(prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "metrics_server_processed_metrics_total",
	}, []string{"type"})).(*prometheus.CounterVec); ok {
		app.processedMetrics = c
	}
	if c, ok := app.register(prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "metrics_server_deleted_metrics_total",
	}, []string{"type"})).(*prometheus.CounterVec); ok {
		app.deletedMetrics = c
	}
	if c, ok := app.register(prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "metrics_server_staled_storage_length",
	}, []string{})).(*prometheus.GaugeVec); ok {
		app.staledStorage = c
	}
	if c, ok := app.register(prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "metrics_server_staled_clean_up_duration_seconds",
		Buckets: prometheus.ExponentialBuckets(0.1, 10.0, 15),
	}, []string{})).(*prometheus.HistogramVec); ok {
		app.staledDuration = c
	}
}

// spawn runs fn in a goroutine tracked by Close.
func (app *App) spawn(fn func()) {
	app.wg.Add(1)
	go func() {
		defer app.wg.Done()
		fn()
	}()
}

// trackCloser remembers a resource to release on Close. It returns false
// (and closes the resource immediately) when the app is already stopping.
func (app *App) trackCloser(key any, closeFn func()) bool {
	app.mu.Lock()
	defer app.mu.Unlock()
	select {
	case <-app.stop:
		closeFn()
		return false
	default:
	}
	if app.closers == nil {
		app.closers = make(map[any]func())
	}
	app.closers[key] = closeFn
	return true
}

func (app *App) untrackCloser(key any) {
	app.mu.Lock()
	delete(app.closers, key)
	app.mu.Unlock()
}

// Close stops all goroutines started by Start, closes listeners and
// connections, shuts the HTTP server down and stops the pusher. It does not
// flush the pusher nor remove socket files; see GracefulShutdown.
func (app *App) Close() {
	app.stopOnce.Do(func() {
		app.mu.Lock()
		if app.stop != nil {
			close(app.stop)
		}
		for _, fn := range app.closers {
			fn()
		}
		app.closers = nil
		srv := app.httpSrv
		app.mu.Unlock()
		if srv != nil {
			_ = shutdownHTTP(srv, 2*time.Second)
		}
		if app.pusher != nil {
			app.pusher.Stop()
		}
	})
	app.wg.Wait()
}

// StartApp parses the command line, starts every component and blocks
// forever; the process exits from the signal handler.
func StartApp() {
	InitFlags()
	if _, err := start(); err != nil {
		log.Fatalf("start: %v", err)
	}
	select {}
}

// Start parses args with fs, starts every component and returns the running
// app. Call Close to stop it.
func Start(fs *flag.FlagSet, args []string) (*App, error) {
	if err := ParseFlags(fs, args); err != nil {
		return nil, err
	}
	return start()
}

func start() (*App, error) {
	if pyroscopeURL != "" {
		Pyroscope()
	}
	if metricCleanUp && metricTTL <= 0 {
		return nil, fmt.Errorf("-metric-ttl must be positive, got %v", metricTTL)
	}
	if pushMode && vmagentURL != "" && (vmagentPushInterval <= 0 || vmagentPushTimeout <= 0) {
		return nil, fmt.Errorf("-vmagent-push-interval and -vmagent-push-timeout must be positive")
	}

	app := &App{
		RawData:      make(chan RawDataMessage, 512),
		MetricBuffer: make(chan MetricBufferMessage, 1),
		LocalMetric:  make(chan metric.Metric),
		stop:         make(chan struct{}),
	}
	runningApp.Store(app)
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
			app.pusher = pusher.NewVmagentPusher(vmagentURL, vmagentPushInterval, vmagentPushTimeout, app.gatherer(),
				pusher.WithFormat(pushFormat))
			for _, c := range app.pusher.Collectors() {
				if err := app.registerer().Register(c); err != nil {
					log.Warnf("register pusher collector: %v", err)
				}
			}
			go app.pusher.Run()
			log.Printf("Push-mode enabled: exporting to %s every %s, format %s (-push-format=%s)",
				vmagentURL, vmagentPushInterval, app.pusher.Format(), pushFormat)
		} else {
			log.Warnf("Push-mode enabled but -vmagent-url is empty; Prometheus metrics will not be exported")
		}
	} else {
		app.spawn(app.MetricServer)
	}

	go app.SignalHandler()
	app.spawn(app.RawDataParser)
	app.spawn(app.MetricParser)
	app.spawn(app.LocalMetricProcessor)
	app.spawn(app.CollectorUDSServerPool)
	app.spawn(app.CollectorUDSServer)

	ready.Store(true)
	return app, nil
}

// removeStaleSocket deletes a leftover unix socket at path. Anything that is
// not a socket is left alone so that a misconfigured -uds cannot delete
// arbitrary files.
func removeStaleSocket(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%s exists and is not a socket", path)
	}
	return os.Remove(path)
}
