package processor

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/grafana/pyroscope-go"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	log "github.com/sirupsen/logrus"
)

// HTTP server limits protecting the /metrics endpoint from slow clients.
const (
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = 30 * time.Second
	httpWriteTimeout      = 60 * time.Second
	httpIdleTimeout       = 120 * time.Second
	httpMaxHeaderBytes    = 64 << 10
)

// exitFunc terminates the process; replaced in tests.
var exitFunc = os.Exit

func (app *App) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.InstrumentMetricHandler(app.registerer(), promhttp.HandlerFor(app.gatherer(), promhttp.HandlerOpts{})))
	// Readiness: 503 from SIGTERM on, so the pod is taken out of rotation
	// during -shutdown-delay. /readyz is an alias of /health.
	readiness := func(w http.ResponseWriter, _ *http.Request) {
		if ready.Load() {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}
	mux.HandleFunc("/health", readiness)
	mux.HandleFunc("/readyz", readiness)
	// Liveness: 200 as long as the process serves HTTP, also while it shuts
	// down, so that a liveness probe does not kill it during -shutdown-delay.
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return http.AllowQuerySemicolons(mux)
}

func (app *App) newHTTPServer(addr string) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           app.httpHandler(),
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
		MaxHeaderBytes:    httpMaxHeaderBytes,
	}
}

// serveHTTP serves /metrics, /health, /readyz and /livez on addr until Close. It returns nil
// after a clean shutdown.
func (app *App) serveHTTP(addr string) error {
	server := app.newHTTPServer(addr)
	app.mu.Lock()
	select {
	case <-app.stop:
		app.mu.Unlock()
		return nil
	default:
	}
	app.httpSrv = server
	app.mu.Unlock()

	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (app *App) MetricServer() {
	log.Printf("Expose metrics on http://0.0.0.0%v/metrics", socket)
	if err := app.serveHTTP(socket); err != nil {
		log.Fatalf("Server error: %v", err)
	}
}

func (app *App) SignalHandler() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	handleSignals(signals)
}

func handleSignals(signals <-chan os.Signal) {
	sig := <-signals
	log.Printf("Received signal: %v", sig)
	GracefulShutdown(shutdownDelay)
}

// GracefulShutdown marks the app not ready, waits shutdownDelay, stops
// ingestion and processes every event received so far (bounded by
// shutdownDrainTimeout, see Drain), then flushes the pusher, stops the app
// and exits the process. Closing the listeners removes exactly the socket
// files this process created.
func GracefulShutdown(shutdownDelay time.Duration) {
	ready.Store(false)
	log.Printf("Shutting down")
	time.Sleep(shutdownDelay)

	if app := runningApp.Load(); app != nil {
		if !app.Drain(shutdownDrainTimeout) {
			log.Warnf("Shutdown: drain did not complete within %s; events still in flight are lost", shutdownDrainTimeout)
		}
		if app.pusher != nil {
			app.pusher.Stop()
			if err := app.pusher.Flush(); err != nil {
				log.Warnf("final flush to vmagent failed: %v; metrics for this run may be lost", err)
			}
		}
		app.Close()
	}
	exitFunc(0)
}

// shutdownHTTP gracefully stops srv within the given timeout.
func shutdownHTTP(srv *http.Server, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return srv.Shutdown(ctx)
}

func Pyroscope() {
	// These 2 lines are only required if you're using mutex or block profiling
	// Read the explanation below for how to set these rates:
	runtime.SetMutexProfileFraction(5)
	runtime.SetBlockProfileRate(5)

	_, err := pyroscope.Start(pyroscope.Config{
		ApplicationName: "metrics-server",

		// replace this with the address of pyroscope server
		ServerAddress: pyroscopeURL,

		// you can disable logging by setting this to nil
		Logger: pyroscope.StandardLogger,

		// optionally, if authentication is enabled, specify the API key:
		// AuthToken:    os.Getenv("PYROSCOPE_AUTH_TOKEN"),

		// you can provide static tags via a map:
		Tags: map[string]string{"hostname": os.Getenv("HOSTNAME")},

		ProfileTypes: []pyroscope.ProfileType{
			// these profile types are enabled by default:
			pyroscope.ProfileCPU,
			pyroscope.ProfileAllocObjects,
			pyroscope.ProfileAllocSpace,
			pyroscope.ProfileInuseObjects,
			pyroscope.ProfileInuseSpace,

			// these profile types are optional:
			pyroscope.ProfileGoroutines,
			pyroscope.ProfileMutexCount,
			pyroscope.ProfileMutexDuration,
			pyroscope.ProfileBlockCount,
			pyroscope.ProfileBlockDuration,
		},
	})
	if err != nil {
		log.Warnf("pyroscope start failed: %v", err)
	}
}
