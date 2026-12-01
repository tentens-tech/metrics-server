package processor

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
	"github.com/tentens-tech/metrics-server/pkg/pusher"
)

func TestHTTPHandler_HealthAndMetrics(t *testing.T) {
	app, _ := newTestApp(t)
	app.processMetric(metric.Metric{Name: "served_total", Operation: "inc", Value: 4})
	h := app.httpHandler()

	tests := []struct {
		name       string
		ready      bool
		path       string
		wantStatus int
		wantBody   string
	}{
		{"health ready", true, "/health", 200, ""},
		{"health not ready", false, "/health", 503, ""},
		{"readyz ready", true, "/readyz", 200, ""},
		{"readyz not ready", false, "/readyz", 503, ""},
		{"livez ready", true, "/livez", 200, ""},
		{"livez stays 200 while shutting down", false, "/livez", 200, ""},
		{"metrics", true, "/metrics", 200, "served_total 4"},
		{"metrics with semicolon query", true, "/metrics?a=1;b=2", 200, "served_total 4"},
		{"unknown path", true, "/nope", 404, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ready.Store(tc.ready)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, httptest.NewRequest("GET", tc.path, nil))
			if rr.Code != tc.wantStatus {
				t.Errorf("status = %d, want %d", rr.Code, tc.wantStatus)
			}
			if !strings.Contains(rr.Body.String(), tc.wantBody) {
				t.Errorf("body missing %q", tc.wantBody)
			}
		})
	}
}

func TestHTTPHandler_KeepsPromhttpSelfMetrics(t *testing.T) {
	app, reg := newTestApp(t)
	h := app.httpHandler()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest("GET", "/metrics", nil))
	if family(t, reg, "promhttp_metric_handler_requests_total") == nil {
		t.Error("promhttp_metric_handler_requests_total must be exposed as before")
	}
	if family(t, reg, "promhttp_metric_handler_requests_in_flight") == nil {
		t.Error("promhttp_metric_handler_requests_in_flight must be exposed as before")
	}
	// A second handler on the same registerer must not break.
	_ = app.httpHandler()
}

func TestNewHTTPServer_Timeouts(t *testing.T) {
	app, _ := newTestApp(t)
	srv := app.newHTTPServer(":0")
	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 || srv.MaxHeaderBytes <= 0 {
		t.Errorf("server limits not set: %+v", srv)
	}
}

func TestServeHTTP_ServesAndClosesCleanly(t *testing.T) {
	app, _ := newTestApp(t)
	addr := freeAddr(t)
	ready.Store(true)
	errc := make(chan error, 1)
	go func() { errc <- app.serveHTTP(addr) }()

	waitFor(t, "http", func() bool {
		resp, err := http.Get("http://" + addr + "/health")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == 200
	})
	app.Close()
	if err := <-errc; err != nil {
		t.Errorf("serveHTTP after Close = %v", err)
	}
}

func TestServeHTTP_AddressInUse(t *testing.T) {
	app, _ := newTestApp(t)
	addr := freeAddr(t)
	other, _ := newTestApp(t)
	go func() { _ = other.serveHTTP(addr) }()
	waitFor(t, "first server", func() bool {
		resp, err := http.Get("http://" + addr + "/health")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return true
	})
	if err := app.serveHTTP(addr); err == nil {
		t.Error("expected listen error")
	}
}

func TestServeHTTP_AfterClose(t *testing.T) {
	app, _ := newTestApp(t)
	app.Close()
	if err := app.serveHTTP("127.0.0.1:0"); err != nil {
		t.Errorf("got %v", err)
	}
}

func TestHandleSignals_RunsGracefulShutdown(t *testing.T) {
	resetGlobals(t)
	codes := make(chan int, 1)
	exitFunc = func(c int) { codes <- c }
	shutdownDelay = 0
	ready.Store(true)
	sig := make(chan os.Signal, 1)
	sig <- syscall.SIGTERM
	handleSignals(sig)
	if c := <-codes; c != 0 {
		t.Errorf("exit code %d", c)
	}
	if ready.Load() {
		t.Error("ready must be false after shutdown")
	}
}

func TestGracefulShutdown_FlushesPusherAndRemovesOwnSockets(t *testing.T) {
	app, reg := newTestApp(t)
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		mu.Unlock()
	}))
	defer srv.Close()

	dir := shortDir(t)
	uds = dir + "/main.sock"
	udsPool = dir + "/pool.sock"
	app.pusher = pusher.NewVmagentPusher(srv.URL, time.Hour, time.Second, reg)
	go app.pusher.Run()
	app.processMetric(metric.Metric{Name: "final_total", Operation: "inc", Value: 9})
	runningApp.Store(app)
	app.spawn(app.CollectorUDSServer)
	app.spawn(app.CollectorUDSServerPool)
	dialUDS(t, uds)
	dialUDS(t, udsPool)

	codes := make(chan int, 1)
	exitFunc = func(c int) { codes <- c }
	ready.Store(true)
	GracefulShutdown(0)

	if c := <-codes; c != 0 {
		t.Errorf("exit code %d", c)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 1 || !strings.Contains(bodies[0], "final_total 9") {
		t.Errorf("final flush missing, bodies = %v", bodies)
	}
	for _, p := range []string{uds, udsPool} {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Errorf("%s should be removed (err=%v)", p, err)
		}
	}
}

func TestGracefulShutdown_DoesNotRemoveForeignFiles(t *testing.T) {
	app, _ := newTestApp(t)
	foreign := sockPath(t, "foreign.txt")
	if err := os.WriteFile(foreign, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	uds = foreign
	app.CollectorUDSServer() // refuses to listen on a regular file
	runningApp.Store(app)
	exitFunc = func(int) {}
	GracefulShutdown(0)
	if _, err := os.Stat(foreign); err != nil {
		t.Errorf("foreign file removed: %v", err)
	}
}

func TestGracefulShutdown_FlushFailureIsLogged(t *testing.T) {
	app, reg := newTestApp(t)
	hook := captureLogs(t)
	app.pusher = pusher.NewVmagentPusher("http://127.0.0.1:1/", time.Hour, 200*time.Millisecond, reg)
	app.processMetric(metric.Metric{Name: "x_total", Operation: "inc", Value: 1})
	runningApp.Store(app)
	exitFunc = func(int) {}
	GracefulShutdown(10 * time.Millisecond)
	if !hasLog(hook, log.WarnLevel, "final flush to vmagent failed") {
		t.Error("expected flush failure warning")
	}
}

func TestGracefulShutdown_WithoutApp(t *testing.T) {
	resetGlobals(t)
	runningApp.Store(nil)
	called := false
	exitFunc = func(int) { called = true }
	GracefulShutdown(0)
	if !called {
		t.Error("exit not called")
	}
}

func TestShutdownHTTP(t *testing.T) {
	app, _ := newTestApp(t)
	srv := app.newHTTPServer("127.0.0.1:0")
	if err := shutdownHTTP(srv, time.Second); err != nil {
		t.Error(err)
	}
}

var _ = prometheus.DefaultRegisterer
