package pusher

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func registryWithCounter(t *testing.T) *prometheus.Registry {
	t.Helper()
	reg := prometheus.NewRegistry()
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "test_events_total",
		Help: "test counter",
	}, []string{"kind"})
	if err := reg.Register(counter); err != nil {
		t.Fatalf("register counter: %v", err)
	}
	counter.WithLabelValues("ok").Add(3)
	return reg
}

func TestPushOnce_Success(t *testing.T) {
	var gotMethod, gotPath, gotCT string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotCT = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	reg := registryWithCounter(t)
	p := NewVmagentPusher(srv.URL+"/api/v1/import/prometheus", time.Hour, 2*time.Second, reg)

	if err := p.Flush(); err != nil {
		t.Fatalf("Flush returned error: %v", err)
	}

	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/api/v1/import/prometheus" {
		t.Errorf("path = %q, want /api/v1/import/prometheus", gotPath)
	}
	if !strings.HasPrefix(gotCT, "text/plain") {
		t.Errorf("Content-Type = %q, want text/plain prefix", gotCT)
	}
	if !bytes.Contains(gotBody, []byte("test_events_total{kind=\"ok\"} 3")) {
		t.Errorf("body missing expected metric line, got: %s", gotBody)
	}
}

type errGatherer struct{}

func (errGatherer) Gather() ([]*dto.MetricFamily, error) {
	return nil, fmt.Errorf("boom")
}

func TestPushOnce_Server5xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	reg := registryWithCounter(t)
	p := NewVmagentPusher(srv.URL, time.Hour, 2*time.Second, reg)

	if err := p.Flush(); err == nil {
		t.Fatalf("Flush: expected error, got nil")
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("error_5xx")); got != 1 {
		t.Errorf("error_5xx counter = %v, want 1", got)
	}
}

func TestPushOnce_Server4xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	reg := registryWithCounter(t)
	p := NewVmagentPusher(srv.URL, time.Hour, 2*time.Second, reg)

	if err := p.Flush(); err == nil {
		t.Fatalf("Flush: expected error, got nil")
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("error_4xx")); got != 1 {
		t.Errorf("error_4xx counter = %v, want 1", got)
	}
}

func TestPushOnce_NetworkError(t *testing.T) {
	reg := registryWithCounter(t)
	// port 1 is privileged and refused on almost every system
	p := NewVmagentPusher("http://127.0.0.1:1/api/v1/import/prometheus", time.Hour, 500*time.Millisecond, reg)

	if err := p.Flush(); err == nil {
		t.Fatalf("Flush: expected error, got nil")
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("error_transport")); got != 1 {
		t.Errorf("error_transport counter = %v, want 1", got)
	}
}

func TestPushOnce_GatherError(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called = true
	}))
	defer srv.Close()

	p := NewVmagentPusher(srv.URL, time.Hour, 2*time.Second, errGatherer{})
	if err := p.Flush(); err == nil {
		t.Fatalf("Flush: expected error, got nil")
	}
	if called {
		t.Errorf("HTTP handler called despite Gather error")
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("error_gather")); got != 1 {
		t.Errorf("error_gather counter = %v, want 1", got)
	}
}

func TestPushOnce_Timeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(500 * time.Millisecond)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	reg := registryWithCounter(t)
	p := NewVmagentPusher(srv.URL, time.Hour, 50*time.Millisecond, reg)

	if err := p.Flush(); err == nil {
		t.Fatalf("Flush: expected error, got nil")
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("error_transport")); got != 1 {
		t.Errorf("error_transport counter = %v, want 1", got)
	}
}

func TestRunStopsOnSignal(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	reg := registryWithCounter(t)
	p := NewVmagentPusher(srv.URL, 20*time.Millisecond, 1*time.Second, reg)

	go p.Run()
	time.Sleep(70 * time.Millisecond) // allow ~2-3 ticks

	stopped := make(chan struct{})
	go func() {
		p.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("Stop() did not return within 200ms")
	}

	if atomic.LoadInt32(&hits) == 0 {
		t.Errorf("expected at least one push during Run, got none")
	}
}

func TestFlush_AfterStop(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	reg := registryWithCounter(t)
	p := NewVmagentPusher(srv.URL, time.Hour, 1*time.Second, reg)

	go p.Run()
	p.Stop()

	if err := p.Flush(); err != nil {
		t.Fatalf("Flush after Stop: %v", err)
	}
	if hits != 1 {
		t.Errorf("expected 1 flush POST, got %d", hits)
	}
}

func TestStop_ConcurrentCalls(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	reg := registryWithCounter(t)
	p := NewVmagentPusher(srv.URL, 50*time.Millisecond, 1*time.Second, reg)

	go p.Run()
	// Wait briefly so Run is definitely selecting on stop.
	time.Sleep(20 * time.Millisecond)

	// Fire multiple concurrent Stop calls. Without sync.Once this panics.
	const n = 8
	done := make(chan struct{}, n)
	for i := 0; i < n; i++ {
		go func() {
			p.Stop()
			done <- struct{}{}
		}()
	}
	for i := 0; i < n; i++ {
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("concurrent Stop call %d did not return", i)
		}
	}
}
