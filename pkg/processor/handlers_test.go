package processor

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
)

func TestProcessMetric_CounterGaugeHistogram(t *testing.T) {
	tests := []struct {
		name   string
		events []metric.Metric
		series string
		labels map[string]string
		want   float64
	}{
		{
			name: "counter accumulates deltas",
			events: []metric.Metric{
				{Name: "c_total", Labels: map[string]string{"a": "1"}, Operation: "inc", Value: 1},
				{Name: "c_total", Labels: map[string]string{"a": "1"}, Operation: "inc", Value: 2.5},
			},
			series: "c_total", labels: map[string]string{"a": "1"}, want: 3.5,
		},
		{
			name: "counter label values are independent series",
			events: []metric.Metric{
				{Name: "c2_total", Labels: map[string]string{"a": "1"}, Operation: "inc", Value: 1},
				{Name: "c2_total", Labels: map[string]string{"a": "2"}, Operation: "inc", Value: 4},
			},
			series: "c2_total", labels: map[string]string{"a": "2"}, want: 4,
		},
		{
			name: "counter without labels",
			events: []metric.Metric{
				{Name: "c3_total", Operation: "inc", Value: 7},
			},
			series: "c3_total", labels: map[string]string{}, want: 7,
		},
		{
			name: "gauge overwrites",
			events: []metric.Metric{
				{Name: "g", Labels: map[string]string{"k": "v"}, Operation: "set", Value: 10},
				{Name: "g", Labels: map[string]string{"k": "v"}, Operation: "set", Value: -3},
			},
			series: "g", labels: map[string]string{"k": "v"}, want: -3,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			app, reg := newTestApp(t)
			for _, m := range tc.events {
				app.processMetric(m)
			}
			if got := value(t, reg, tc.series, tc.labels); got != tc.want {
				t.Errorf("%s%v = %v, want %v", tc.series, tc.labels, got, tc.want)
			}
		})
	}
}

func TestProcessMetric_HelpIsExported(t *testing.T) {
	app, reg := newTestApp(t)
	app.processMetric(metric.Metric{Name: "with_help", Help: "my help", Operation: "inc", Value: 1})
	if got := family(t, reg, "with_help").GetHelp(); got != "my help" {
		t.Errorf("help = %q", got)
	}
}

func TestProcessMetric_ProcessedCounter(t *testing.T) {
	app, reg := newTestApp(t)
	for _, op := range []string{"inc", "inc", "set", "obs", "bogus", ""} {
		app.processMetric(metric.Metric{Name: "m_" + op + "x", Operation: op, Value: 1})
	}
	want := map[string]float64{"inc": 2, "set": 1, "obs": 1}
	for typ, n := range want {
		if got := value(t, reg, "metrics_server_processed_metrics_total", map[string]string{"type": typ}); got != n {
			t.Errorf("processed{type=%s} = %v, want %v", typ, got, n)
		}
	}
	for _, typ := range []string{"bogus", "", "unknown"} {
		if find(t, reg, "metrics_server_processed_metrics_total", map[string]string{"type": typ}) != nil {
			t.Errorf("unknown operation %q was counted as processed", typ)
		}
	}
	if got := value(t, reg, "metrics_server_events_dropped_total", map[string]string{"reason": DropUnknownOp}); got != 2 {
		t.Errorf("dropped{reason=unknown_op} = %v, want 2", got)
	}
}

func TestProcessMetric_DroppedEventsAreNotCountedAsProcessed(t *testing.T) {
	app, reg := newTestApp(t)
	app.processMetric(metric.Metric{Name: "conflict", Labels: map[string]string{"a": "1"}, Operation: "inc", Value: 1})
	dropped := []metric.Metric{
		{Name: "conflict", Labels: map[string]string{"b": "1"}, Operation: "inc", Value: 1}, // registration conflict
		{Name: "neg_total", Operation: "inc", Value: -1},                                    // invalid increment
		{Name: "conflict", Labels: map[string]string{"c": "1"}, Operation: "set", Value: 1}, // conflict on gauge
		{Name: "bad_hist", Operation: "obs", Value: 1, Factor: 0.5},                         // invalid buckets
	}
	for _, m := range dropped {
		app.processMetric(m)
	}
	if got := value(t, reg, "metrics_server_processed_metrics_total", map[string]string{"type": "inc"}); got != 1 {
		t.Errorf("processed{type=inc} = %v, want 1", got)
	}
	for _, typ := range []string{"set", "obs"} {
		if find(t, reg, "metrics_server_processed_metrics_total", map[string]string{"type": typ}) != nil {
			t.Errorf("dropped %s event was counted as processed", typ)
		}
	}
}

func TestProcessMetric_UnknownOperationWarns(t *testing.T) {
	app, _ := newTestApp(t)
	hook := captureLogs(t)
	app.processMetric(metric.Metric{Name: "x", Operation: "zzz"})
	if !hasLog(hook, log.WarnLevel, "Unknown metric format") {
		t.Error("expected warning for unknown operation")
	}
}

func TestProcessMetric_LabelSetMismatchIsDroppedAndCounted(t *testing.T) {
	tests := []struct {
		name string
		op   string
	}{
		{"counter", "inc"},
		{"gauge", "set"},
		{"histogram", "obs"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			app, reg := newTestApp(t)
			hook := captureLogs(t)
			name := "mismatch_" + tc.name
			first := map[string]string{"a": "1"}
			app.processMetric(metric.Metric{Name: name, Labels: first, Operation: tc.op, Value: 1})
			// every event with the conflicting label keys is dropped, not
			// only the first one
			for i := 0; i < 3; i++ {
				app.processMetric(metric.Metric{Name: name, Labels: map[string]string{"b": "1"}, Operation: tc.op, Value: 1})
			}

			if !hasLog(hook, log.ErrorLevel, "cannot register it") {
				t.Error("expected a registration error log")
			}
			if got := value(t, reg, "metrics_server_events_dropped_total", map[string]string{"reason": DropRegistrationConflict}); got != 3 {
				t.Errorf("dropped{registration_conflict} = %v, want 3", got)
			}
			mf := family(t, reg, name)
			if mf == nil || len(mf.GetMetric()) != 1 {
				t.Fatalf("expected exactly the first series to be exported, got %v", mf)
			}
			if got := labelsOf(mf.GetMetric()[0]); !reflect.DeepEqual(got, first) {
				t.Errorf("exported labels = %v", got)
			}
			// the rejected vector must not be stored: nothing may update a
			// collector that is never exposed
			idx := LabelKV{"b", "1"}
			sIndex := idx.ToLI(name)
			if app.MetricRegistry.Counter[sIndex] != nil || app.MetricRegistry.Gauge[sIndex] != nil || app.MetricRegistry.Histogram[sIndex] != nil {
				t.Error("unregistered vector was stored in the registry")
			}
		})
	}
}

func TestProcessMetric_InvalidNameIsDroppedAndCountedEveryTime(t *testing.T) {
	app, reg := newTestApp(t)
	for i := 0; i < 2; i++ {
		app.processMetric(metric.Metric{Name: "bad name", Labels: map[string]string{"__bad": "x"}, Operation: "set", Value: 1})
	}
	if got := value(t, reg, "metrics_server_events_dropped_total", map[string]string{"reason": DropRegistrationConflict}); got != 2 {
		t.Errorf("dropped{registration_conflict} = %v, want 2", got)
	}
	if len(app.MetricRegistry.Gauge) != 0 {
		t.Error("invalid vector was stored in the registry")
	}
}

func TestProcessMetric_ReusesIdenticalRegisteredCollector(t *testing.T) {
	app, reg := newTestApp(t)
	existing := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "shared_total"}, []string{"a"})
	reg.MustRegister(existing)
	existing.WithLabelValues("1").Add(2)

	app.processMetric(metric.Metric{Name: "shared_total", Labels: map[string]string{"a": "1"}, Operation: "inc", Value: 3})
	if got := value(t, reg, "shared_total", map[string]string{"a": "1"}); got != 5 {
		t.Errorf("shared_total = %v, want 5 (the registered collector is reused)", got)
	}
	if app.MetricRegistry.Counter[(&LabelKV{"a", "1"}).ToLI("shared_total")] != existing {
		t.Error("the already registered collector should be stored")
	}
}

func TestProcessMetric_AlreadyRegisteredWithOtherTypeIsDropped(t *testing.T) {
	app, reg := newTestApp(t)
	// same descriptor (name, help, label keys), but a gauge
	reg.MustRegister(prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "typed"}, []string{"a"}))
	app.processMetric(metric.Metric{Name: "typed", Labels: map[string]string{"a": "1"}, Operation: "inc", Value: 1})
	if got := value(t, reg, "metrics_server_events_dropped_total", map[string]string{"reason": DropRegistrationConflict}); got != 1 {
		t.Errorf("dropped{registration_conflict} = %v, want 1", got)
	}
	if len(app.MetricRegistry.Counter) != 0 {
		t.Error("counter stored although the name is a gauge")
	}
}

func TestDroppedEvents_AllReasonsAreExported(t *testing.T) {
	_, reg := newTestApp(t)
	for _, r := range dropReasons {
		if got := value(t, reg, "metrics_server_events_dropped_total", map[string]string{"reason": r}); got != 0 {
			t.Errorf("dropped{%s} = %v, want 0", r, got)
		}
	}
}

func TestDropLogger_RateLimitsPerReason(t *testing.T) {
	now := time.Unix(0, 0)
	d := &dropLogger{interval: time.Minute, now: func() time.Time { return now }}
	if ok, n := d.allow("a"); !ok || n != 0 {
		t.Fatalf("first message: %v %d", ok, n)
	}
	if ok, _ := d.allow("a"); ok {
		t.Error("second message within the interval must be suppressed")
	}
	if ok, _ := d.allow("b"); !ok {
		t.Error("other reasons are limited separately")
	}
	_, _ = d.allow("a")
	now = now.Add(time.Minute)
	if ok, n := d.allow("a"); !ok || n != 2 {
		t.Errorf("after the interval: %v, suppressed %d, want true, 2", ok, n)
	}
}

func TestDrop_LogsRateLimitedAndCountsAll(t *testing.T) {
	app, reg := newTestApp(t)
	hook := captureLogs(t)
	for i := 0; i < 5; i++ {
		app.processMetric(metric.Metric{Name: "neg_total", Operation: "inc", Value: -1})
	}
	if got := value(t, reg, "metrics_server_events_dropped_total", map[string]string{"reason": DropInvalidValue}); got != 5 {
		t.Errorf("dropped{invalid_value} = %v, want 5", got)
	}
	n := 0
	for _, e := range hook.AllEntries() {
		if strings.Contains(e.Message, "not a valid increment") {
			n++
		}
	}
	if n != 1 {
		t.Errorf("logged %d times, want 1 (rate-limited)", n)
	}
}

func TestProcessCounter_InvalidIncrements(t *testing.T) {
	for name, v := range map[string]float64{"negative": -1, "nan": math.NaN()} {
		t.Run(name, func(t *testing.T) {
			app, reg := newTestApp(t)
			app.processMetric(metric.Metric{Name: "bad_inc", Operation: "inc", Value: v})
			if family(t, reg, "bad_inc") != nil {
				t.Error("counter with invalid increment must not be created")
			}
		})
	}
}

func TestProcessMetric_RecoversFromPanic(t *testing.T) {
	app, _ := newTestApp(t)
	app.processedMetrics = nil // forces a nil dereference after processing
	hook := captureLogs(t)
	app.processMetric(metric.Metric{Name: "panics", Operation: "inc", Value: 1})
	if !hasLog(hook, log.ErrorLevel, "Dropping metric panics") {
		t.Error("panic was not contained and logged")
	}
}

func TestProcessMetric_InvalidNamesDoNotPanic(t *testing.T) {
	tests := []metric.Metric{
		{Name: "", Operation: "inc", Value: 1},
		{Name: "bad name", Operation: "set", Value: 1},
		{Name: "ok_name", Labels: map[string]string{"1bad": "x"}, Operation: "inc", Value: 1},
		{Name: "ok_name2", Labels: map[string]string{"__reserved": "x"}, Operation: "obs", Value: 1},
	}
	for _, m := range tests {
		t.Run(m.Name, func(t *testing.T) {
			app, _ := newTestApp(t)
			app.processMetric(m)
		})
	}
}

func TestBuildBuckets(t *testing.T) {
	tests := []struct {
		name    string
		m       metric.Metric
		want    []float64
		wantLen int
		wantErr bool
	}{
		{name: "default linear 20x10", m: metric.Metric{}, wantLen: 20, want: []float64{0, 10, 20}},
		{name: "linear start width count", m: metric.Metric{Start: 5, Width: 2, Buckets: 4}, want: []float64{5, 7, 9, 11}},
		{name: "exponential range", m: metric.Metric{Min: 1, Max: 8, Buckets: 4}, want: []float64{1, 2, 4, 8}},
		{name: "exponential factor from 0.1", m: metric.Metric{Factor: 2, Buckets: 3}, want: []float64{0.1, 0.2, 0.4}},
		{name: "custom", m: metric.Metric{CustomBuckets: []float64{1, 5, 50}}, want: []float64{1, 5, 50}},
		{name: "min/max wins over factor and custom", m: metric.Metric{Min: 1, Max: 4, Buckets: 3, Factor: 3, CustomBuckets: []float64{9}}, want: []float64{1, 2, 4}},
		{name: "factor wins over custom", m: metric.Metric{Factor: 10, Buckets: 2, CustomBuckets: []float64{9}}, want: []float64{0.1, 1}},
		{name: "only min falls through to linear", m: metric.Metric{Min: 1, Buckets: 2}, want: []float64{0, 10}},
		{name: "negative bucket count", m: metric.Metric{Buckets: -1}, wantErr: true},
		{name: "too many buckets", m: metric.Metric{Buckets: MaxHistogramBuckets + 1}, wantErr: true},
		{name: "too many custom buckets", m: metric.Metric{CustomBuckets: make([]float64, MaxHistogramBuckets+1)}, wantErr: true},
		{name: "max not above min", m: metric.Metric{Min: 5, Max: 5}, wantErr: true},
		{name: "range with a single bucket", m: metric.Metric{Min: 1, Max: 5, Buckets: 1}, wantErr: true},
		{name: "factor must exceed one", m: metric.Metric{Factor: 1}, wantErr: true},
		{name: "custom not increasing", m: metric.Metric{CustomBuckets: []float64{5, 1}}, wantErr: true},
		{name: "custom duplicates", m: metric.Metric{CustomBuckets: []float64{1, 1}}, wantErr: true},
		{name: "unused buckets ignored for custom list", m: metric.Metric{Buckets: -5, CustomBuckets: []float64{1, 2}}, want: []float64{1, 2}},
		{name: "unused huge buckets ignored for custom list", m: metric.Metric{Buckets: 100000, CustomBuckets: []float64{1, 2}}, want: []float64{1, 2}},
		{name: "unused oversized custom list ignored for factor", m: metric.Metric{Factor: 2, Buckets: 2, CustomBuckets: make([]float64, MaxHistogramBuckets+5)}, want: []float64{0.1, 0.2}},
		{name: "unused invalid factor ignored for min/max", m: metric.Metric{Min: 1, Max: 4, Buckets: 3, Factor: 0.5}, want: []float64{1, 2, 4}},
		{name: "negative width", m: metric.Metric{Width: -1, Buckets: 3}, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := buildBuckets(tc.m)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if tc.wantLen != 0 && len(got) != tc.wantLen {
				t.Errorf("len = %d, want %d", len(got), tc.wantLen)
			}
			if len(got) < len(tc.want) {
				t.Fatalf("got %v, want prefix %v", got, tc.want)
			}
			for i, w := range tc.want {
				if math.Abs(got[i]-w) > 1e-9 {
					t.Errorf("bucket[%d] = %v, want %v (all: %v)", i, got[i], w, got)
				}
			}
			if tc.wantLen == 0 && len(got) != len(tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestProcessHistogram(t *testing.T) {
	app, reg := newTestApp(t)
	labels := map[string]string{"route": "/x"}
	for _, v := range []float64{1, 5, 5, 50} {
		app.processMetric(metric.Metric{
			Name: "latency", Labels: labels, Operation: "obs", Value: v,
			CustomBuckets: []float64{2, 10},
		})
	}
	m := find(t, reg, "latency", labels)
	if m == nil {
		t.Fatal("histogram series missing")
	}
	h := m.GetHistogram()
	if h.GetSampleCount() != 4 || h.GetSampleSum() != 61 {
		t.Errorf("count/sum = %d/%v, want 4/61", h.GetSampleCount(), h.GetSampleSum())
	}
	got := map[float64]uint64{}
	for _, b := range h.GetBucket() {
		got[b.GetUpperBound()] = b.GetCumulativeCount()
	}
	if want := map[float64]uint64{2: 1, 10: 3}; !reflect.DeepEqual(got, want) {
		t.Errorf("buckets = %v, want %v", got, want)
	}
}

func TestProcessHistogram_DefaultBuckets(t *testing.T) {
	app, reg := newTestApp(t)
	app.processMetric(metric.Metric{Name: "def_hist", Operation: "obs", Value: 3})
	h := find(t, reg, "def_hist", map[string]string{}).GetHistogram()
	if n := len(h.GetBucket()); n != HistogramBucketCount {
		t.Errorf("bucket count = %d, want %d", n, HistogramBucketCount)
	}
	if h.GetBucket()[1].GetUpperBound() != HistogramBucketWidth {
		t.Errorf("width = %v", h.GetBucket()[1].GetUpperBound())
	}
}

func TestProcessHistogram_InvalidBucketsAreDropped(t *testing.T) {
	app, reg := newTestApp(t)
	hook := captureLogs(t)
	app.processMetric(metric.Metric{Name: "bad_hist", Operation: "obs", Value: 1, CustomBuckets: []float64{3, 2, 1}})
	if family(t, reg, "bad_hist") != nil {
		t.Error("histogram with invalid buckets must not be registered")
	}
	if !hasLog(hook, log.ErrorLevel, "dropped") {
		t.Error("expected drop to be logged")
	}
	// A later valid observation with the same label set can still create it.
	app.processMetric(metric.Metric{Name: "bad_hist", Operation: "obs", Value: 1, CustomBuckets: []float64{1, 2, 3}})
	if family(t, reg, "bad_hist") == nil {
		t.Error("valid retry should register the histogram")
	}
}

func TestLocalMetricProcessor_Loop(t *testing.T) {
	app, reg := newTestApp(t)
	app.spawn(app.LocalMetricProcessor)
	app.LocalMetric <- metric.Metric{Name: "loop_total", Labels: map[string]string{"a": "b"}, Operation: "inc", Value: 2}
	app.LocalMetric <- metric.Metric{Name: "loop_total", Labels: map[string]string{"a": "b"}, Operation: "inc", Value: 3}
	waitFor(t, "counter", func() bool {
		m := find(t, reg, "loop_total", map[string]string{"a": "b"})
		return m != nil && m.GetCounter().GetValue() == 5
	})
}

func TestTTLCleanUp_DeletesStaleSeries(t *testing.T) {
	app, reg := newTestApp(t)
	metricCleanUp = true
	metricTTL = -time.Second // every deadline is already in the past
	app.MetricRegistry.Deadline = map[string]*MetricTTL{}

	lbl := map[string]string{"a": "1"}
	app.processMetric(metric.Metric{Name: "ttl_c", Labels: lbl, Operation: "inc", Value: 1})
	app.processMetric(metric.Metric{Name: "ttl_g", Labels: lbl, Operation: "set", Value: 1})
	app.processMetric(metric.Metric{Name: "ttl_h", Labels: lbl, Operation: "obs", Value: 1})
	if got := len(app.MetricRegistry.Deadline); got != 3 {
		t.Fatalf("deadlines = %d, want 3", got)
	}
	for _, n := range []string{"ttl_c", "ttl_g", "ttl_h"} {
		if find(t, reg, n, lbl) == nil {
			t.Fatalf("%s should exist before the clean up", n)
		}
	}

	app.processMetric(metric.Metric{Name: "other", Operation: "set", Value: 1})
	app.CleanUpStaledMetrics()

	for _, n := range []string{"ttl_c", "ttl_g", "ttl_h"} {
		if find(t, reg, n, lbl) != nil {
			t.Errorf("%s should have been deleted", n)
		}
	}
	// "other" is itself already expired (negative TTL), so it is deleted too.
	for typ, want := range map[string]float64{"inc": 1, "set": 2, "obs": 1} {
		if got := value(t, reg, "metrics_server_deleted_metrics_total", map[string]string{"type": typ}); got != want {
			t.Errorf("deleted{type=%s} = %v, want %v", typ, got, want)
		}
	}
	if got := len(app.MetricRegistry.Deadline); got != 0 {
		t.Errorf("remaining deadlines = %d, want 0", got)
	}
	if got := value(t, reg, "metrics_server_staled_storage_length", map[string]string{}); got != 0 {
		t.Errorf("staled storage length = %v", got)
	}
	if find(t, reg, "metrics_server_staled_clean_up_duration_seconds", map[string]string{}).GetHistogram().GetSampleCount() != 1 {
		t.Error("clean up duration was not observed")
	}
}

func TestTTLCleanUp_KeepsFreshSeries(t *testing.T) {
	app, reg := newTestApp(t)
	metricCleanUp = true
	metricTTL = time.Hour

	lbl := map[string]string{"a": "1"}
	app.processMetric(metric.Metric{Name: "fresh_c", Labels: lbl, Operation: "inc", Value: 1})
	app.processMetric(metric.Metric{Name: "fresh_c", Labels: lbl, Operation: "inc", Value: 1})
	app.CleanUpStaledMetrics()
	app.processMetric(metric.Metric{Name: "fresh_c", Labels: lbl, Operation: "inc", Value: 1})

	if got := value(t, reg, "fresh_c", lbl); got != 3 {
		t.Errorf("fresh_c = %v, want 3", got)
	}
	if got := len(app.MetricRegistry.Deadline); got != 1 {
		t.Errorf("deadlines = %d, want 1 (same series refreshed)", got)
	}
}

func TestProcessMetric_DoesNotCleanUp(t *testing.T) {
	// The clean-up runs on its ticker in LocalMetricProcessor, not per event.
	app, reg := newTestApp(t)
	metricCleanUp = true
	metricTTL = -time.Second
	app.processMetric(metric.Metric{Name: "kept_g", Operation: "set", Value: 1})
	app.processMetric(metric.Metric{Name: "kept_g", Operation: "set", Value: 2})
	if got := value(t, reg, "kept_g", map[string]string{}); got != 2 {
		t.Errorf("kept_g = %v, want 2", got)
	}
}

func TestLocalMetricProcessor_CleansUpWithoutEvents(t *testing.T) {
	app, reg := newTestApp(t)
	metricCleanUp = true
	metricTTL = -time.Second // expired as soon as it is set
	tick := make(chan time.Time)
	app.MetricRegistry.CleanUpPeriod = &time.Ticker{C: tick}
	app.MetricRegistry.Deadline = map[string]*MetricTTL{}
	app.spawn(app.LocalMetricProcessor)

	app.LocalMetric <- metric.Metric{Name: "idle_g", Labels: map[string]string{"a": "1"}, Operation: "set", Value: 1}
	waitFor(t, "series", func() bool { return find(t, reg, "idle_g", map[string]string{"a": "1"}) != nil })
	// no further events: the tick alone removes the series
	tick <- time.Now()
	waitFor(t, "clean up", func() bool { return find(t, reg, "idle_g", map[string]string{"a": "1"}) == nil })
	waitFor(t, "deleted counter", func() bool {
		m := find(t, reg, "metrics_server_deleted_metrics_total", map[string]string{"type": "set"})
		return m != nil && m.GetCounter().GetValue() == 1
	})
}

func TestLocalMetricProcessor_ReturnsWhenInputIsClosed(t *testing.T) {
	app, _ := newTestApp(t)
	done := make(chan struct{})
	go func() { app.LocalMetricProcessor(); close(done) }()
	close(app.LocalMetric)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("LocalMetricProcessor did not return")
	}
}

func TestTTLCleanUp_UnknownTypeAndMissingVec(t *testing.T) {
	app, reg := newTestApp(t)
	metricCleanUp = true
	past := time.Now().Add(-time.Minute)
	lv := LabelKV{"a", "1"}
	app.MetricRegistry.Deadline = map[string]*MetricTTL{
		lv.ToLVI("weird"):  {Name: "weird", Type: "zzz", LabelKV: lv, Time: past},
		lv.ToLVI("absent"): {Name: "absent", Type: "inc", LabelKV: lv, Time: past},
	}
	app.CleanUpStaledMetrics()
	if n := len(app.MetricRegistry.Deadline); n != 0 {
		t.Errorf("deadlines left = %d, want 0", n)
	}
	if got := value(t, reg, "metrics_server_deleted_metrics_total", map[string]string{"type": "zzz"}); got != 1 {
		t.Errorf("deleted{zzz} = %v", got)
	}
}

func TestCleanUp_DisabledOrWithoutTicker(t *testing.T) {
	app, reg := newTestApp(t)
	app.CleanUpStaledMetrics() // disabled
	if find(t, reg, "metrics_server_staled_clean_up_duration_seconds", map[string]string{}) != nil {
		t.Error("disabled clean up must not run")
	}
	metricCleanUp = true
	app.CleanUpStaledMetrics() // enabled but no ticker: must not panic
	app.MetricRegistry.AddDeadline(&MetricTTL{Name: "n", LabelKV: LabelKV{"a", "b"}})
	if len(app.MetricRegistry.Deadline) != 1 {
		t.Error("AddDeadline should lazily create the deadline map")
	}
}

func TestAddDeadline_DisabledIsNoop(t *testing.T) {
	r := &MetricRegistry{}
	metricCleanUpSet(t, false)
	r.AddDeadline(&MetricTTL{Name: "x"})
	if r.Deadline != nil {
		t.Error("deadline recorded although clean up is disabled")
	}
}

func metricCleanUpSet(t *testing.T, v bool) {
	t.Helper()
	old := metricCleanUp
	metricCleanUp = v
	t.Cleanup(func() { metricCleanUp = old })
}

func BenchmarkProcessMetric(b *testing.B) {
	app := &App{}
	app.SetRegistry(prometheus.NewRegistry())
	app.InitMetrics()
	app.MetricRegistry.Counter = map[string]*prometheus.CounterVec{}
	app.MetricRegistry.Gauge = map[string]*prometheus.GaugeVec{}
	app.MetricRegistry.Histogram = map[string]*prometheus.HistogramVec{}
	m := metric.Metric{Name: "bench_total", Labels: map[string]string{"a": "1", "b": "2"}, Operation: "inc", Value: 1}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		app.processMetric(m)
	}
}
