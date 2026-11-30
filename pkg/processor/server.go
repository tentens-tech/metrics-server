package processor

import (
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/grafana/pyroscope-go"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	log "github.com/sirupsen/logrus"
)

func (app *App) MetricServer() {
	log.Printf("Expose metrics on http://0.0.0.0%v/metrics", socket)
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if ready {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	handler := http.AllowQuerySemicolons(mux)
	server := &http.Server{
		Addr:    socket,
		Handler: handler,
	}
	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("Server error: %v", err)
	}
}

func (app *App) SignalHandler() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGKILL)
	sig := <-signals
	//close(signals)
	log.Printf("Received signal: %v", sig)
	GracefulShutdown(shutdownDelay)
}

func GracefulShutdown(shutdownDelay time.Duration) {
	ready = false
	log.Printf("Shutting down")
	time.Sleep(shutdownDelay)

	if runningApp != nil && runningApp.pusher != nil {
		runningApp.pusher.Stop()
		if err := runningApp.pusher.Flush(); err != nil {
			log.Warnf("final flush to vmagent failed: %v; metrics for this run may be lost", err)
		}
	}

	var udsList []string
	if udsPool != "" {
		udsList = strings.Split(udsPool, ",")
	}
	udsList = append(udsList, uds)
	for _, udsPath := range udsList {
		err := os.Remove(udsPath)
		if err != nil {
			log.Errorf("Cannot delete uds file %v", err)
		}
	}
	os.Exit(0)
}

func Pyroscope() {
	// These 2 lines are only required if you're using mutex or block profiling
	// Read the explanation below for how to set these rates:
	runtime.SetMutexProfileFraction(5)
	runtime.SetBlockProfileRate(5)

	pyroscope.Start(pyroscope.Config{
		ApplicationName: "metrics-server",

		// replace this with the address of pyroscope server
		ServerAddress: pyroscopeUrl,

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
}
