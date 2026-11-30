package processor

import (
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/tentens-tech/metrics-server/pkg/pusher"
)

func startArgs(t *testing.T, args ...string) (*App, error) {
	t.Helper()
	resetGlobals(t)
	startRegistry = prometheus.NewRegistry()
	t.Cleanup(func() { startRegistry = nil })
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	app, err := Start(fs, args)
	if app != nil {
		t.Cleanup(app.Close)
	}
	return app, err
}

func TestStart_PullMode(t *testing.T) {
	addr := freeAddr(t)
	sock := sockPath(t, "pull.sock")
	app, err := startArgs(t, "-uds="+sock, "-socket="+addr, "-extra-labels=env:test")
	if err != nil {
		t.Fatal(err)
	}
	if app.pusher != nil {
		t.Error("pull mode must not create a pusher")
	}
	conn := dialUDS(t, sock)
	_, _ = conn.Write([]byte(`{"name":"start_pull_total","labels":{"a":"1"},"op":"inc","value":2}` + "\n"))
	_, _ = conn.Write([]byte(`not json at all` + "\n"))
	_, _ = conn.Write([]byte(`{"name":"start_pull_total","labels":{"a":"1"},"op":"inc","value":3}` + "\n"))

	waitFor(t, "metrics", func() bool {
		resp, err := http.Get("http://" + addr + "/metrics")
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return strings.Contains(string(b), `start_pull_total{a="1",env="test"} 5`)
	})
	resp, err := http.Get("http://" + addr + "/health")
	if err != nil || resp.StatusCode != 200 {
		t.Errorf("health: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	app.Close()
	if _, err := http.Get("http://" + addr + "/health"); err == nil {
		t.Error("http server still running after Close")
	}
}

func TestStart_PushMode(t *testing.T) {
	var mu sync.Mutex
	var last string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		last = string(b)
		mu.Unlock()
	}))
	defer srv.Close()

	sock := sockPath(t, "push.sock")
	pool := sockPath(t, "pool.sock")
	addr := freeAddr(t)
	app, err := startArgs(t, "-uds="+sock, "-uds-pool="+pool, "-socket="+addr, "-remote=1",
		"-vmagent-url="+srv.URL, "-vmagent-push-interval=20ms", "-vmagent-push-timeout=1s", "-uds-mode=0600")
	if err != nil {
		t.Fatal(err)
	}
	if app.pusher == nil {
		t.Fatal("push mode must create a pusher")
	}
	conn := dialUDS(t, pool)
	_, _ = conn.Write([]byte(`{"name":"start_push_gauge","op":"set","value":42}`))
	waitFor(t, "push", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(last, "start_push_gauge 42")
	})
	if _, err := http.Get("http://" + addr + "/metrics"); err == nil {
		t.Error("push mode must not start the HTTP server")
	}
}

func TestStart_PushModeRemoteWrite(t *testing.T) {
	var mu sync.Mutex
	var gotCT, gotEnc string
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotCT, gotEnc, gotPath = r.Header.Get("Content-Type"), r.Header.Get("Content-Encoding"), r.URL.Path
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	sock := sockPath(t, "rw.sock")
	// the default -push-format=auto picks remote write for /api/v1/write
	app, err := startArgs(t, "-uds="+sock, "-remote=1", "-vmagent-url="+srv.URL+"/api/v1/write",
		"-vmagent-push-interval=20ms", "-vmagent-push-timeout=1s")
	if err != nil {
		t.Fatal(err)
	}
	if app.pusher == nil || app.pusher.Format() != pusher.FormatRemoteWrite {
		t.Fatalf("pusher = %v, want remote-write", app.pusher)
	}
	waitFor(t, "remote write push", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return gotPath == "/api/v1/write" && gotCT == "application/x-protobuf" && gotEnc == "snappy"
	})
}

func TestStart_PushModeTextOverride(t *testing.T) {
	sock := sockPath(t, "text.sock")
	app, err := startArgs(t, "-uds="+sock, "-remote=1", "-vmagent-url=http://127.0.0.1:1/api/v1/write",
		"-push-format=text", "-vmagent-push-interval=1h")
	if err != nil {
		t.Fatal(err)
	}
	if app.pusher == nil || app.pusher.Format() != pusher.FormatText {
		t.Fatalf("pusher = %v, want text", app.pusher)
	}
}

func TestStart_PushModeWithoutURL(t *testing.T) {
	sock := sockPath(t, "nourl.sock")
	app, err := startArgs(t, "-uds="+sock, "-remote=1", "-vmagent-url=")
	if err != nil {
		t.Fatal(err)
	}
	if app.pusher != nil {
		t.Error("no pusher expected without a URL")
	}
}

func TestStart_CleanUpEnabled(t *testing.T) {
	sock := sockPath(t, "ttl.sock")
	app, err := startArgs(t, "-uds="+sock, "-socket="+freeAddr(t), "-metric-clean-up", "-metric-ttl=1h")
	if err != nil {
		t.Fatal(err)
	}
	if app.MetricRegistry.Deadline == nil || app.MetricRegistry.CleanUpPeriod == nil {
		t.Error("clean up state not initialised")
	}
	app.MetricRegistry.CleanUpPeriod.Stop()
}

func TestStart_Errors(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{"bad flag", []string{"-bogus"}},
		{"zero ttl with clean up", []string{"-metric-clean-up", "-metric-ttl=0"}},
		{"zero push interval", []string{"-remote=1", "-vmagent-url=http://x", "-vmagent-push-interval=0"}},
		{"zero push timeout", []string{"-remote=1", "-vmagent-url=http://x", "-vmagent-push-timeout=0"}},
		{"bad uds mode", []string{"-uds-mode=nope"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			app, err := startArgs(t, tc.args...)
			if err == nil {
				t.Errorf("expected error, got app %v", app)
			}
		})
	}
}

func TestStart_RepeatedWithFreshFlagSets(t *testing.T) {
	// Regression: the second start used to panic with "flag redefined".
	for i := 0; i < 2; i++ {
		sock := sockPath(t, "rep.sock")
		app, err := startArgs(t, "-uds="+sock, "-socket="+freeAddr(t))
		if err != nil {
			t.Fatal(err)
		}
		dialUDS(t, sock)
		app.Close()
		time.Sleep(10 * time.Millisecond)
	}
}

func TestInitMetrics_SharesCollectorsOnRepeat(t *testing.T) {
	app, reg := newTestApp(t)
	second := &App{}
	second.SetRegistry(reg)
	second.InitMetrics()
	if second.processedMetrics != app.processedMetrics {
		t.Error("second InitMetrics should reuse the registered collectors")
	}
}

func TestClose_Idempotent(t *testing.T) {
	app, _ := newTestApp(t)
	app.Close()
	app.Close()
	(&App{}).Close() // zero value must not panic
}

func TestDefaultRegistryHelpers(t *testing.T) {
	app := &App{}
	if app.registerer() == nil || app.gatherer() == nil {
		t.Error("defaults must not be nil")
	}
}
