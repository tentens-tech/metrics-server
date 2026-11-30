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
	// connection while waiting for a complete JSON object. Together with
	// MaxConnections it caps the reassembly memory at 64 MiB.
	MaxPayloadSize = 64 << 10
	// MaxHistogramBuckets bounds the bucket count a client may request.
	MaxHistogramBuckets = 1000
	// MaxConnections bounds the number of simultaneously served UDS clients.
	MaxConnections = 1024
)

// Bounds of the shutdown drain, see Drain. Variables so that tests can
// shorten them.
var (
	// shutdownDrainTimeout bounds the whole drain: connections and pipeline.
	shutdownDrainTimeout = 5 * time.Second
	// connDrainGrace is how long connected clients may keep sending after the
	// listeners are closed, before their connections are closed.
	connDrainGrace = time.Second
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
	droppedEvents    *prometheus.CounterVec
	dropLog          dropLogger

	// Registerer and Gatherer select the Prometheus registry used for both
	// application and self metrics. They default to the process-wide default
	// registry when nil.
	Registerer prometheus.Registerer
	Gatherer   prometheus.Gatherer

	pusher *pusher.VmagentPusher

	// lifecycle
	stop      chan struct{}
	stopOnce  sync.Once
	wg        sync.WaitGroup
	connSeq   atomic.Uint64
	mu        sync.Mutex
	listeners map[any]func()
	conns     map[any]func()
	httpSrv   *http.Server

	// ingest tracks the accept loops and connection handlers, the only
	// senders on RawData, so that Drain knows when RawData can be closed.
	ingest    sync.WaitGroup
	draining  bool
	drainOnce sync.Once
	drained   bool
	// pipelineDone is closed when the pipeline started by startPipeline has
	// returned; nil when it was not started that way.
	pipelineDone chan struct{}
}

var runningApp atomic.Pointer[App]

// startRegistry, when set, is the registry of the apps created by Start
// instead of the default registry. Tests set it to isolate their metrics.
var startRegistry *prometheus.Registry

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
	if c, ok := app.register(prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "metrics_server_events_dropped_total",
		Help: "Metric events that were dropped, by reason",
	}, []string{"reason"})).(*prometheus.CounterVec); ok {
		app.droppedEvents = c
		for _, r := range dropReasons {
			c.WithLabelValues(r)
		}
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

// spawnIngest runs fn in a goroutine tracked by Close and by Drain. It may
// only be called by a goroutine that is itself tracked by ingest, or before
// the app runs.
func (app *App) spawnIngest(fn func()) {
	app.ingest.Add(1)
	app.spawn(func() {
		defer app.ingest.Done()
		fn()
	})
}

// trackListener remembers a listener to close on Drain or Close and counts
// its accept loop in ingest. It returns false (and closes the listener) when
// the app is already draining or stopping.
func (app *App) trackListener(key any, closeFn func()) bool {
	app.mu.Lock()
	defer app.mu.Unlock()
	if app.stopping() || app.draining {
		closeFn()
		return false
	}
	if app.listeners == nil {
		app.listeners = make(map[any]func())
	}
	app.listeners[key] = closeFn
	app.ingest.Add(1)
	return true
}

// untrackListener forgets the listener and ends its accept loop in ingest.
func (app *App) untrackListener(key any) {
	app.mu.Lock()
	delete(app.listeners, key)
	app.mu.Unlock()
	app.ingest.Done()
}

// trackConn remembers a client connection to close on Drain or Close. It
// returns false (and closes the connection) when the app is already stopping.
func (app *App) trackConn(key any, closeFn func()) bool {
	app.mu.Lock()
	defer app.mu.Unlock()
	if app.stopping() {
		closeFn()
		return false
	}
	if app.conns == nil {
		app.conns = make(map[any]func())
	}
	app.conns[key] = closeFn
	return true
}

func (app *App) untrackConn(key any) {
	app.mu.Lock()
	delete(app.conns, key)
	app.mu.Unlock()
}

// stopping reports whether Close was called.
func (app *App) stopping() bool {
	select {
	case <-app.stop:
		return true
	default:
		return false
	}
}

// startPipeline starts the stages between RawData and the registry. Drain
// closes RawData and waits for them to process everything.
func (app *App) startPipeline() {
	done := make(chan struct{})
	app.pipelineDone = done
	app.spawn(app.RawDataParser)
	app.spawn(app.MetricParser)
	app.spawn(func() {
		defer close(done)
		app.LocalMetricProcessor()
	})
}

// waitGroupTimeout waits for wg for at most d and reports whether it returned.
func waitGroupTimeout(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	t := time.NewTimer(max(d, 0))
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

// Drain stops ingestion and processes every event received so far, so that
// a final push sees them. It closes the listeners (no new connections, the
// socket files are removed), lets connected clients finish for up to
// connDrainGrace and then closes their connections, waits for the connection
// handlers, and then closes RawData so that the pipeline processes what is
// queued and stops. The whole drain is bounded by timeout; it reports whether
// it completed. Drain does not stop the HTTP server or the pusher, see Close.
// Only the first call drains; later calls return its result.
func (app *App) Drain(timeout time.Duration) bool {
	app.drainOnce.Do(func() { app.drained = app.drain(timeout) })
	return app.drained
}

func (app *App) drain(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)

	app.mu.Lock()
	if app.stopping() {
		app.mu.Unlock()
		return false
	}
	app.draining = true
	for _, fn := range app.listeners {
		fn()
	}
	app.listeners = nil
	app.mu.Unlock()

	if !waitGroupTimeout(&app.ingest, min(connDrainGrace, time.Until(deadline))) {
		app.mu.Lock()
		n := len(app.conns)
		for _, fn := range app.conns {
			fn()
		}
		app.conns = nil
		app.mu.Unlock()
		log.Printf("Shutdown: closed %d client connections that were still open after %s", n, connDrainGrace)
		if !waitGroupTimeout(&app.ingest, time.Until(deadline)) {
			log.Warnf("Shutdown: connection handlers did not finish within %s", timeout)
			return false
		}
	}

	if app.pipelineDone == nil {
		return true
	}
	// Every sender on RawData has returned, so it can be closed; each stage
	// closes the input of the next one when its own input is drained.
	close(app.RawData)
	t := time.NewTimer(max(time.Until(deadline), 0))
	defer t.Stop()
	select {
	case <-app.pipelineDone:
		return true
	case <-t.C:
		log.Warnf("Shutdown: queued events were not processed within %s", timeout)
		return false
	}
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
		for _, fn := range app.listeners {
			fn()
		}
		app.listeners = nil
		for _, fn := range app.conns {
			fn()
		}
		app.conns = nil
		srv := app.httpSrv
		app.mu.Unlock()
		if app.MetricRegistry.CleanUpPeriod != nil {
			app.MetricRegistry.CleanUpPeriod.Stop()
		}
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
// forever; the process exits from the signal handler. When a component cannot
// start, e.g. a socket cannot be created, it exits with status 1.
func StartApp() {
	InitFlags()
	if _, err := start(); err != nil {
		log.Fatalf("Cannot start: %v", err)
	}
	select {}
}

// Start parses args with fs, starts every component and returns the running
// app. Every socket is created before Start returns and before /health turns
// ready; if one cannot be created Start returns an error. Call Close to stop
// the app.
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

	// Create every socket first: a socket that cannot be created must fail
	// the start instead of leaving a ready server that ingests nothing.
	paths := udsPaths()
	listeners, err := listenUDSAll(paths)
	if err != nil {
		return nil, err
	}

	app := &App{
		RawData:      make(chan RawDataMessage, 512),
		MetricBuffer: make(chan MetricBufferMessage, 1),
		LocalMetric:  make(chan metric.Metric),
		stop:         make(chan struct{}),
	}
	if startRegistry != nil {
		app.SetRegistry(startRegistry)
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
	app.startPipeline()
	for i, l := range listeners {
		app.serveListener(l, paths[i])
	}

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
