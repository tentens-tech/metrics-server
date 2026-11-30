package pusher

import (
	"bytes"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"google.golang.org/protobuf/proto"
)

// ------------------------------------------------------------ test server

type rwRecorded struct {
	method string
	header http.Header
	body   []byte
}

// scriptedServer answers the n-th request with codes[n] (the last code
// repeats) and records every request.
type scriptedServer struct {
	*httptest.Server
	mu    sync.Mutex
	codes []int
	reqs  []rwRecorded
}

func newScriptedServer(t *testing.T, codes ...int) *scriptedServer {
	t.Helper()
	s := &scriptedServer{codes: codes}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		code := s.codes[min(len(s.reqs), len(s.codes)-1)]
		s.reqs = append(s.reqs, rwRecorded{r.Method, r.Header.Clone(), body})
		s.mu.Unlock()
		w.WriteHeader(code)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *scriptedServer) requests() []rwRecorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]rwRecorded(nil), s.reqs...)
}

func newRWPusher(t *testing.T, url string, g prometheus.Gatherer) *VmagentPusher {
	t.Helper()
	p := NewVmagentPusher(url, time.Hour, 2*time.Second, g, WithFormat(FormatRemoteWrite))
	p.now = func() time.Time { return time.UnixMilli(testNowMs) }
	p.retryBackoff = time.Millisecond
	return p
}

func decodeBody(t *testing.T, body []byte) rwRequest {
	t.Helper()
	raw, err := snappy.Decode(nil, body)
	if err != nil {
		t.Fatalf("snappy: %v", err)
	}
	return decodeWriteRequest(t, raw)
}

// -------------------------------------------------------- label sanitising

func TestEncodeRemoteWrite_LabelSanitising(t *testing.T) {
	str := proto.String
	gauge := dto.MetricType_GAUGE
	hist := dto.MetricType_HISTOGRAM
	summary := dto.MetricType_SUMMARY
	lp := func(n, v string) *dto.LabelPair { return &dto.LabelPair{Name: str(n), Value: str(v)} }
	mfs := []*dto.MetricFamily{
		{
			Name: str("g"), Type: &gauge,
			Metric: []*dto.Metric{{
				Label: []*dto.LabelPair{
					lp("env", ""),           // empty: omitted, not counted
					lp("b.c", "x"),          // invalid name
					lp("1abc", "x"),         // invalid name
					lp("", "x"),             // invalid name
					lp("bad", "\xff\xfe"),   // invalid UTF-8
					lp("__name__", "spoof"), // collides with the generated name
					lp("zone", "first"),     // kept
					lp("zone", "second"),    // duplicate of a user label
					lp("le", "user"),        // allowed: no generated le on a gauge
					lp("_ok9", "unicodé ✓"), // valid
				},
				Gauge: &dto.Gauge{Value: proto.Float64(1)},
			}},
		},
		{
			Name: str("h"), Type: &hist,
			Metric: []*dto.Metric{{
				Label: []*dto.LabelPair{lp("le", "user"), lp("a", "1")},
				Histogram: &dto.Histogram{
					SampleCount: proto.Uint64(1), SampleSum: proto.Float64(1),
					Bucket: []*dto.Bucket{{UpperBound: proto.Float64(1), CumulativeCount: proto.Uint64(1)}},
				},
			}},
		},
		{
			Name: str("s"), Type: &summary,
			Metric: []*dto.Metric{{
				Label: []*dto.LabelPair{lp("quantile", "user")},
				Summary: &dto.Summary{
					SampleCount: proto.Uint64(1), SampleSum: proto.Float64(1),
					Quantile: []*dto.Quantile{{Quantile: proto.Float64(0.5), Value: proto.Float64(1)}},
				},
			}},
		},
	}
	e := newTrackingEncoder(testNowMs)
	if err := e.families(mfs); err != nil {
		t.Fatal(err)
	}
	got := seriesMap(t, decodeWriteRequest(t, e.buf), testNowMs)
	assertSeries(t, got, map[string]float64{
		`g{_ok9="unicodé ✓",le="user",zone="first"}`: 1,
		`h_bucket{a="1",le="1"}`:                     1,
		`h_bucket{a="1",le="+Inf"}`:                  1,
		`h_sum{a="1",le="user"}`:                     1,
		`h_count{a="1",le="user"}`:                   1,
		`s{quantile="0.5"}`:                          1,
		`s_sum{quantile="user"}`:                     1,
		`s_count{quantile="user"}`:                   1,
	})
	// g: 3 invalid names, 1 invalid value, __name__ and the second zone;
	// h: le on the two _bucket series; s: quantile on the quantile series.
	d := e.drops
	if d.invalidName != 3 || d.invalidValue != 1 || d.duplicate != 2+2+1 || d.example != "b.c" {
		t.Errorf("drops = %+v", d)
	}
}

func TestEncodeRemoteWrite_CollapsedSeriesAreDeduplicated(t *testing.T) {
	gauge := dto.MetricType_GAUGE
	m := func(v string, val float64) *dto.Metric {
		return &dto.Metric{
			Label: []*dto.LabelPair{{Name: proto.String("a.b"), Value: proto.String(v)}},
			Gauge: &dto.Gauge{Value: proto.Float64(val)},
		}
	}
	e := newTrackingEncoder(testNowMs)
	if err := e.families([]*dto.MetricFamily{{Name: proto.String("g"), Type: &gauge,
		Metric: []*dto.Metric{m("x", 1), m("y", 2)}}}); err != nil {
		t.Fatal(err)
	}
	got := seriesMap(t, decodeWriteRequest(t, e.buf), testNowMs)
	assertSeries(t, got, map[string]float64{"g": 1})
	if e.drops.series != 1 || e.drops.invalidName != 2 || len(e.keys) != 1 {
		t.Errorf("drops = %+v, keys = %d", e.drops, len(e.keys))
	}
}

func TestValidLabelName(t *testing.T) {
	for name, want := range map[string]bool{
		"a": true, "_": true, "__name__": true, "A_9": true, "_9": true,
		"": false, "9a": false, "a-b": false, "a.b": false, "é": false, "a b": false,
	} {
		if got := validLabelName(name); got != want {
			t.Errorf("validLabelName(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestPushOnce_DroppedLabelsWarningIsRateLimited(t *testing.T) {
	hook := logtest.NewGlobal()
	defer hook.Reset()
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "w", Help: "w", ConstLabels: prometheus.Labels{"dotted.name": "x"}, // valid in client_golang, not in remote write 1.0
	}, func() float64 { return 1 }))
	srv := newScriptedServer(t, http.StatusNoContent)
	p := newRWPusher(t, srv.URL, reg)

	warnings := func() int {
		n := 0
		for _, e := range hook.AllEntries() {
			if e.Level == log.WarnLevel && strings.Contains(e.Message, "dropped 1 labels") {
				n++
			}
		}
		return n
	}
	for range 3 {
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if n := warnings(); n != 1 {
		t.Errorf("warnings after 3 pushes = %d, want 1", n)
	}
	p.lastLabelWarn = time.Now().Add(-labelWarnInterval - time.Second)
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := warnings(); n != 2 {
		t.Errorf("warnings after the interval = %d, want 2", n)
	}
}

// ---------------------------------------------------------------- metadata

func TestEncodeRemoteWrite_Unit(t *testing.T) {
	gauge := dto.MetricType_GAUGE
	mk := func(name, unit string) *dto.MetricFamily {
		mf := &dto.MetricFamily{Name: proto.String(name), Help: proto.String("h"), Type: &gauge,
			Metric: []*dto.Metric{{Gauge: &dto.Gauge{Value: proto.Float64(1)}}}}
		if unit != "" {
			mf.Unit = proto.String(unit)
		}
		return mf
	}
	raw, err := encodeRemoteWrite([]*dto.MetricFamily{mk("temp_celsius", "celsius"), mk("plain", "")}, testNowMs)
	if err != nil {
		t.Fatal(err)
	}
	md := decodeWriteRequest(t, raw).metadata
	if len(md) != 2 || md[0].unit != "celsius" || md[0].name != "temp_celsius" || md[1].unit != "" {
		t.Errorf("metadata = %+v", md)
	}
}

// ----------------------------------------------------------------- retries

func TestPushOnce_RemoteWriteRetriesSameBatch(t *testing.T) {
	srv := newScriptedServer(t, 503, 429, 204)
	p := newRWPusher(t, srv.URL, registryWithCounter(t))
	if err := p.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	reqs := srv.requests()
	if len(reqs) != 3 {
		t.Fatalf("requests = %d, want 3", len(reqs))
	}
	for i, r := range reqs[1:] {
		if !bytes.Equal(r.body, reqs[0].body) {
			t.Errorf("retry %d sent a different body", i+1)
		}
	}
	if got := testutil.ToFloat64(p.retries); got != 2 {
		t.Errorf("retries = %v, want 2", got)
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("success")); got != 1 {
		t.Errorf("success = %v, want 1", got)
	}
	if n := testutil.CollectAndCount(p.pushes); n != 1 {
		t.Errorf("push outcomes = %d, want only success", n)
	}
	m := &dto.Metric{}
	_ = p.duration.Write(m)
	if c := m.GetHistogram().GetSampleCount(); c != 3 {
		t.Errorf("duration observations = %d, want one per HTTP call", c)
	}
	_ = p.bytes.Write(m)
	if c := m.GetHistogram().GetSampleCount(); c != 1 {
		t.Errorf("bytes observations = %d, want one per push", c)
	}
}

func TestPushOnce_RemoteWriteRetryLimits(t *testing.T) {
	tests := []struct {
		name      string
		codes     []int
		format    Format
		attempts  int
		wantCalls int
		label     string
	}{
		{"gives up after 3 attempts", []int{500}, FormatRemoteWrite, 3, 3, "error_5xx"},
		{"429 exhausted", []int{429}, FormatRemoteWrite, 3, 3, "error_4xx"},
		{"400 is permanent", []int{400, 204}, FormatRemoteWrite, 3, 1, "error_4xx"},
		{"413 is permanent", []int{413, 204}, FormatRemoteWrite, 3, 1, "error_4xx"},
		{"text is not retried", []int{503, 204}, FormatText, 3, 1, "error_5xx"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := newScriptedServer(t, tc.codes...)
			p := newRWPusher(t, srv.URL, registryWithCounter(t))
			p.format = tc.format
			if err := p.Flush(); err == nil {
				t.Error("Flush succeeded")
			}
			if n := len(srv.requests()); n != tc.wantCalls {
				t.Errorf("requests = %d, want %d", n, tc.wantCalls)
			}
			if got := testutil.ToFloat64(p.retries); got != float64(tc.wantCalls-1) {
				t.Errorf("retries = %v", got)
			}
			if got := testutil.ToFloat64(p.pushes.WithLabelValues(tc.label)); got != 1 {
				t.Errorf("%s = %v, want 1", tc.label, got)
			}
		})
	}
}

func TestPushOnce_RemoteWriteRetriesTransportErrors(t *testing.T) {
	p := newRWPusher(t, "http://127.0.0.1:1/api/v1/write", registryWithCounter(t))
	if err := p.Flush(); err == nil {
		t.Fatal("Flush succeeded")
	}
	if got := testutil.ToFloat64(p.retries); got != 2 {
		t.Errorf("retries = %v, want 2", got)
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("error_transport")); got != 1 {
		t.Errorf("error_transport = %v, want 1", got)
	}

	// A request that cannot be built is not retried.
	p = newRWPusher(t, "http://[::1", registryWithCounter(t))
	_ = p.Flush()
	if got := testutil.ToFloat64(p.retries); got != 0 {
		t.Errorf("retries for an invalid URL = %v", got)
	}
}

func TestPushOnce_RemoteWriteRetryBudget(t *testing.T) {
	srv := newScriptedServer(t, 503)
	p := newRWPusher(t, srv.URL, registryWithCounter(t))
	p.retryBackoff = 300 * time.Millisecond
	start := time.Now()
	// 300ms + 600ms of backoff do not fit in 500ms: only one retry.
	if err := p.pushOnce(t.Context(), 500*time.Millisecond); err == nil {
		t.Fatal("push succeeded")
	}
	if d := time.Since(start); d > 450*time.Millisecond+200*time.Millisecond {
		t.Errorf("push took %v, over its budget", d)
	}
	if n := len(srv.requests()); n != 2 {
		t.Errorf("requests = %d, want 2", n)
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("error_5xx")); got != 1 {
		t.Errorf("error_5xx = %v", got)
	}
}

func TestPushOnce_RemoteWriteRetryBudgetBoundsSlowRetry(t *testing.T) {
	first := true
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		f := first
		first = false
		mu.Unlock()
		if f {
			w.WriteHeader(503)
			return
		}
		_, _ = io.ReadAll(r.Body) // so that the server notices the client going away
		select {
		case <-r.Context().Done(): // the retry hangs until its deadline
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()
	p := newRWPusher(t, srv.URL, registryWithCounter(t))
	p.client.Timeout = 10 * time.Second
	start := time.Now()
	if err := p.pushOnce(t.Context(), 300*time.Millisecond); err == nil {
		t.Fatal("push succeeded")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("push took %v; the retry was not bound to the budget", d)
	}
}

func TestCancel_InterruptsRetryWait(t *testing.T) {
	// Budget large enough for the backoff: cancellation (Stop) must cut the
	// wait short.
	srv := newScriptedServer(t, 503)
	p := NewVmagentPusher(srv.URL, time.Hour, time.Second, registryWithCounter(t), WithFormat(FormatRemoteWrite))
	p.retryBackoff = 10 * time.Minute
	ctxDone := make(chan error, 1)
	go func() { ctxDone <- p.pushOnce(p.ctx, 24*time.Hour) }()
	deadline := time.Now().Add(3 * time.Second)
	for len(srv.requests()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	p.cancel()
	select {
	case err := <-ctxDone:
		if err == nil {
			t.Error("push succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not interrupt the backoff")
	}
	if got := testutil.ToFloat64(p.retries); got != 0 {
		t.Errorf("retries = %v, want 0", got)
	}
}

// ---------------------------------------------------------------- redirects

func TestPushOnce_Redirects(t *testing.T) {
	for _, format := range []Format{FormatText, FormatRemoteWrite} {
		for _, tc := range []struct {
			code    int
			follow  bool
			label   string
			wantErr bool
		}{
			{http.StatusMovedPermanently, false, "error_3xx", true},
			{http.StatusFound, false, "error_3xx", true},
			{http.StatusSeeOther, false, "error_3xx", true},
			{http.StatusTemporaryRedirect, true, "success", false},
			{http.StatusPermanentRedirect, true, "success", false},
		} {
			t.Run(string(format)+"/"+http.StatusText(tc.code), func(t *testing.T) {
				var mu sync.Mutex
				var targetMethods []string
				var targetBody []byte
				mux := http.NewServeMux()
				mux.HandleFunc("/new", func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					targetMethods = append(targetMethods, r.Method)
					targetBody, _ = io.ReadAll(r.Body)
					mu.Unlock()
					w.WriteHeader(http.StatusOK)
				})
				mux.HandleFunc("/old", func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "/new", tc.code)
				})
				srv := httptest.NewServer(mux)
				defer srv.Close()

				p := newRWPusher(t, srv.URL+"/old", registryWithCounter(t))
				p.format = format
				err := p.Flush()
				if (err != nil) != tc.wantErr {
					t.Errorf("err = %v", err)
				}
				if got := testutil.ToFloat64(p.pushes.WithLabelValues(tc.label)); got != 1 {
					t.Errorf("%s = %v, want 1", tc.label, got)
				}
				mu.Lock()
				defer mu.Unlock()
				switch {
				case tc.follow && (len(targetMethods) != 1 || targetMethods[0] != http.MethodPost || len(targetBody) == 0):
					t.Errorf("redirect target got %v with %d bytes, want one POST with the body", targetMethods, len(targetBody))
				case !tc.follow && len(targetMethods) != 0:
					t.Errorf("redirect target got %v, want no request", targetMethods)
				}
				if got := testutil.ToFloat64(p.retries); got != 0 {
					t.Errorf("3xx must not be retried, retries = %v", got)
				}
			})
		}
	}
}

// -------------------------------------------------------------- user agent

func TestPushOnce_RemoteWriteUserAgentVersion(t *testing.T) {
	old := Version
	Version = "v1.2.3"
	defer func() { Version = old }()
	srv := newScriptedServer(t, 204)
	p := newRWPusher(t, srv.URL, registryWithCounter(t))
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	if ua := srv.requests()[0].header.Get("User-Agent"); ua != "metrics-server/v1.2.3" {
		t.Errorf("User-Agent = %q", ua)
	}
}

// ------------------------------------------------------------ stale markers

func staleKeys(req rwRequest) []string {
	var out []string
	for _, s := range req.series {
		if s.samples[0].bits == staleNaN {
			out = append(out, s.key())
		}
	}
	return out
}

func TestPushOnce_StaleMarkers(t *testing.T) {
	reg := prometheus.NewRegistry()
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "q", Help: "q"}, []string{"name"})
	reg.MustRegister(g)
	g.WithLabelValues("a").Set(1)
	g.WithLabelValues("b").Set(2)

	srv := newScriptedServer(t, 204, 500, 204, 204, 204)
	p := newRWPusher(t, srv.URL, reg)
	p.retryAttempts = 1
	push := func(wantErr bool) rwRequest {
		t.Helper()
		if err := p.Flush(); (err != nil) != wantErr {
			t.Fatalf("Flush err = %v", err)
		}
		reqs := srv.requests()
		return decodeBody(t, reqs[len(reqs)-1].body)
	}

	if s := staleKeys(push(false)); len(s) != 0 {
		t.Fatalf("first push has stale markers %v", s)
	}
	g.DeleteLabelValues("b") // as the TTL clean-up does

	// The push fails: the marker is sent again with the next push.
	if s := staleKeys(push(true)); len(s) != 1 || s[0] != `q{name="b"}` {
		t.Fatalf("stale markers = %v", s)
	}
	req := push(false)
	if s := staleKeys(req); len(s) != 1 || s[0] != `q{name="b"}` {
		t.Fatalf("stale markers after the failed push = %v", s)
	}
	for _, s := range req.series {
		v := s.samples[0]
		if s.key() == `q{name="b"}` && (v.ts != testNowMs || !math.IsNaN(v.value)) {
			t.Errorf("stale sample = %+v", v)
		}
		if s.key() == `q{name="a"}` && v.value != 1 {
			t.Errorf("q{name=a} = %+v", v)
		}
	}

	// Sent once successfully: forgotten.
	if s := staleKeys(push(false)); len(s) != 0 {
		t.Fatalf("stale markers repeated: %v", s)
	}
	if len(p.sent) != 1 {
		t.Errorf("tracked series = %d, want 1", len(p.sent))
	}

	// Everything is gone: the push carries only stale markers.
	g.Reset()
	req = push(false)
	if s := staleKeys(req); len(s) != 1 || s[0] != `q{name="a"}` || len(req.series) != 1 {
		t.Fatalf("push without metrics = %v", req.series)
	}
	if len(p.sent) != 0 {
		t.Errorf("tracked series = %d, want 0", len(p.sent))
	}
	n := len(srv.requests())
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	if len(srv.requests()) != n {
		t.Error("pushed although there was nothing to send")
	}
}

func TestPushOnce_TextHasNoStaleMarkers(t *testing.T) {
	reg := prometheus.NewRegistry()
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "q", Help: "q"}, []string{"name"})
	reg.MustRegister(g)
	g.WithLabelValues("a").Set(1)
	srv := newScriptedServer(t, 204)
	p := NewVmagentPusher(srv.URL, time.Hour, time.Second, reg)
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	g.Reset()
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := len(srv.requests()); n != 1 || p.sent != nil {
		t.Errorf("requests = %d, sent = %v", n, p.sent)
	}
}

func TestEncodeRemoteWrite_StaleMarkerBits(t *testing.T) {
	if !math.IsNaN(math.Float64frombits(staleNaN)) || math.Float64bits(math.NaN()) == staleNaN {
		t.Fatal("staleNaN must be a NaN distinct from math.NaN()")
	}
	e := newTrackingEncoder(testNowMs)
	gauge := dto.MetricType_GAUGE
	if err := e.families([]*dto.MetricFamily{{Name: proto.String("x"), Type: &gauge,
		Metric: []*dto.Metric{{Gauge: &dto.Gauge{Value: proto.Float64(math.NaN())}}}}}); err != nil {
		t.Fatal(err)
	}
	prev := e.keys
	e2 := newTrackingEncoder(testNowMs + 1)
	if n := e2.staleMarkers(prev); n != 1 {
		t.Fatalf("markers = %d", n)
	}
	req := decodeWriteRequest(t, e2.buf)
	if len(req.series) != 1 || req.series[0].key() != "x" || req.series[0].samples[0].bits != staleNaN ||
		req.series[0].samples[0].ts != testNowMs+1 {
		t.Errorf("series = %+v", req.series)
	}
	// A regular NaN value is not a stale marker.
	if s := decodeWriteRequest(t, e.buf).series[0].samples[0]; s.bits == staleNaN {
		t.Error("math.NaN() encoded as a stale marker")
	}
}
