package processor

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
	"github.com/tentens-tech/metrics-server/pkg/pusher"
)

func TestPushModeEndToEnd(t *testing.T) {
	var (
		mu       sync.Mutex
		lastBody string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		lastBody = string(body)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tmp := t.TempDir()
	udsPath := filepath.Join(tmp, "push.sock")

	resetGlobals(t)
	app := &App{
		stop:         make(chan struct{}),
		RawData:      make(chan RawDataMessage, 16),
		MetricBuffer: make(chan MetricBufferMessage, 16),
		LocalMetric:  make(chan metric.Metric, 16),
	}
	app.MetricRegistry.Counter = make(map[string]*prometheus.CounterVec)
	app.MetricRegistry.Gauge = make(map[string]*prometheus.GaugeVec)
	app.MetricRegistry.Histogram = make(map[string]*prometheus.HistogramVec)
	reg := prometheus.NewRegistry()
	app.SetRegistry(reg)
	app.InitMetrics()
	t.Cleanup(app.Close)

	uds = udsPath
	udsPool = ""

	app.pusher = pusher.NewVmagentPusher(srv.URL, 50*time.Millisecond, 1*time.Second, reg)
	go app.pusher.Run()

	app.spawn(app.RawDataParser)
	app.spawn(app.MetricParser)
	app.spawn(app.LocalMetricProcessor)
	app.spawn(app.CollectorUDSServer)

	// Wait for the UDS file to appear.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := net.Dial("unix", udsPath); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	conn, err := net.Dial("unix", udsPath)
	if err != nil {
		t.Fatalf("dial uds: %v", err)
	}
	payloads := []string{
		`{"name":"dp_test_counter_push","labels":{"a":"1"},"op":"inc","value":1}` + "\n",
		`{"name":"dp_test_counter_push","labels":{"a":"1"},"op":"inc","value":2}` + "\n",
		`{"name":"dp_test_gauge_push","labels":{"b":"x"},"op":"set","value":42}` + "\n",
	}
	for _, p := range payloads {
		if _, err := conn.Write([]byte(p)); err != nil {
			t.Fatalf("write payload: %v", err)
		}
	}
	conn.Close()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		body := lastBody
		mu.Unlock()
		if strings.Contains(body, `dp_test_counter_push{a="1"} 3`) &&
			strings.Contains(body, `dp_test_gauge_push{b="x"} 42`) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Fatalf("expected metrics not found in pushed body. last body:\n%s", lastBody)
}
