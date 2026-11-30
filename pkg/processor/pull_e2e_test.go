package processor

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
)

func TestPullModeEndToEnd(t *testing.T) {
	tmp := t.TempDir()
	udsPath := filepath.Join(tmp, "test.sock")

	// Reserve a free port for the metrics HTTP server.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()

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
	socket = fmt.Sprintf(":%d", port)

	app.spawn(app.RawDataParser)
	app.spawn(app.MetricParser)
	app.spawn(app.LocalMetricProcessor)
	app.spawn(app.CollectorUDSServer)
	app.spawn(app.MetricServer)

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
		`{"name":"dp_test_counter_pull","labels":{"a":"1"},"op":"inc","value":1}` + "\n",
		`{"name":"dp_test_counter_pull","labels":{"a":"1"},"op":"inc","value":2}` + "\n",
		`{"name":"dp_test_gauge_pull","labels":{"b":"x"},"op":"set","value":42}` + "\n",
	}
	for _, p := range payloads {
		if _, err := conn.Write([]byte(p)); err != nil {
			t.Fatalf("write payload: %v", err)
		}
	}
	conn.Close()

	url := fmt.Sprintf("http://127.0.0.1:%d/metrics", port)
	var body string
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			body = string(b)
			if strings.Contains(body, `dp_test_counter_pull{a="1"} 3`) &&
				strings.Contains(body, `dp_test_gauge_pull{b="x"} 42`) {
				goto done
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("expected metrics not found in /metrics. body:\n%s", body)
done:
	if strings.Contains(body, `data_source=`) {
		t.Errorf("body contains forbidden label data_source")
	}
	if strings.Contains(body, `source_app=`) {
		t.Errorf("body contains forbidden label source_app")
	}
}
