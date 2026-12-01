package processor

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"

	"github.com/tentens-tech/metrics-server/pkg/metric"
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// resetGlobals snapshots the package level configuration and restores it when
// the test ends.
func resetGlobals(t *testing.T) {
	t.Helper()
	savedParsed := udsModeParsed
	savedPushFormat := pushFormat
	saved := struct {
		debug, metricCleanUp, pushMode                bool
		ready                                         bool
		socket, uds, udsPool, udsModeFlag, remote     string
		vmagentURL, labelsFilePath, pyroscopeURL      string
		udsMode                                       os.FileMode
		pushInterval, pushTimeout, shutdownDelay, ttl time.Duration
		extraLabels                                   map[string]string
		exit                                          func(int)
	}{
		debug, metricCleanUp, pushMode, ready.Load(),
		socket, uds, udsPool, udsModeFlag, remote,
		vmagentURL, labelsFilePath, pyroscopeURL,
		udsMode,
		vmagentPushInterval, vmagentPushTimeout, shutdownDelay, metricTTL,
		extraLabels, exitFunc,
	}
	t.Cleanup(func() {
		pushFormat = savedPushFormat
		debug, metricCleanUp, pushMode = saved.debug, saved.metricCleanUp, saved.pushMode
		ready.Store(saved.ready)
		socket, uds, udsPool, udsModeFlag, remote = saved.socket, saved.uds, saved.udsPool, saved.udsModeFlag, saved.remote
		vmagentURL, labelsFilePath, pyroscopeURL = saved.vmagentURL, saved.labelsFilePath, saved.pyroscopeURL
		udsMode = saved.udsMode
		udsModeParsed = savedParsed
		vmagentPushInterval, vmagentPushTimeout, shutdownDelay, metricTTL = saved.pushInterval, saved.pushTimeout, saved.shutdownDelay, saved.ttl
		extraLabels, exitFunc = saved.extraLabels, saved.exit
		runningApp.Store(nil)
		log.SetLevel(log.InfoLevel)
	})
	extraLabels = map[string]string{}
	udsModeParsed = false
	udsMode = 0
	metricCleanUp = false
	pushMode = false
}

// newTestApp returns an app wired to a private registry. Goroutines started
// by the test are stopped by Close on cleanup.
func newTestApp(t *testing.T) (*App, *prometheus.Registry) {
	t.Helper()
	resetGlobals(t)
	reg := prometheus.NewRegistry()
	app := &App{
		RawData:      make(chan RawDataMessage, 16),
		MetricBuffer: make(chan MetricBufferMessage, 16),
		LocalMetric:  make(chan metric.Metric, 16),
		stop:         make(chan struct{}),
	}
	app.MetricRegistry.Counter = make(map[string]*prometheus.CounterVec)
	app.MetricRegistry.Gauge = make(map[string]*prometheus.GaugeVec)
	app.MetricRegistry.Histogram = make(map[string]*prometheus.HistogramVec)
	app.SetRegistry(reg)
	app.InitMetrics()
	t.Cleanup(app.Close)
	return app, reg
}

// shortDir returns a temp dir with a path short enough for unix sockets.
func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ms")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func sockPath(t *testing.T, name string) string {
	t.Helper()
	return filepath.Join(shortDir(t), name)
}

// freeAddr returns a localhost address with a currently unused TCP port.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func dialUDS(t *testing.T, path string) net.Conn {
	t.Helper()
	var conn net.Conn
	waitFor(t, "uds "+path, func() bool {
		c, err := net.Dial("unix", path)
		if err != nil {
			return false
		}
		conn = c
		return true
	})
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func family(t *testing.T, reg prometheus.Gatherer, name string) *dto.MetricFamily {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			return mf
		}
	}
	return nil
}

func labelsOf(m *dto.Metric) map[string]string {
	out := map[string]string{}
	for _, lp := range m.GetLabel() {
		out[lp.GetName()] = lp.GetValue()
	}
	return out
}

// find returns the series of family name whose labels equal want.
func find(t *testing.T, reg prometheus.Gatherer, name string, want map[string]string) *dto.Metric {
	t.Helper()
	mf := family(t, reg, name)
	if mf == nil {
		return nil
	}
	for _, m := range mf.GetMetric() {
		got := labelsOf(m)
		if len(got) != len(want) {
			continue
		}
		match := true
		for k, v := range want {
			if got[k] != v {
				match = false
			}
		}
		if match {
			return m
		}
	}
	return nil
}

func value(t *testing.T, reg prometheus.Gatherer, name string, labels map[string]string) float64 {
	t.Helper()
	m := find(t, reg, name, labels)
	if m == nil {
		t.Fatalf("series %s%v not found", name, labels)
	}
	switch {
	case m.Counter != nil:
		return m.GetCounter().GetValue()
	case m.Gauge != nil:
		return m.GetGauge().GetValue()
	default:
		t.Fatalf("series %s%v has no scalar value", name, labels)
		return 0
	}
}

func hasLog(hook *logtest.Hook, level log.Level, substr string) bool {
	for _, e := range hook.AllEntries() {
		if e.Level == level && strings.Contains(e.Message, substr) {
			return true
		}
	}
	return false
}

// captureLogs routes logrus output to a hook for the duration of the test.
func captureLogs(t *testing.T) *logtest.Hook {
	t.Helper()
	hook := logtest.NewGlobal()
	t.Cleanup(func() { hook.Reset(); log.StandardLogger().ReplaceHooks(make(log.LevelHooks)) })
	return hook
}
