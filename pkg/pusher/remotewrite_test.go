package pusher

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ---------------------------------------------------------------- decoder

type rwSample struct {
	value float64
	bits  uint64
	ts    int64
}

type rwSeries struct {
	labels  []label
	samples []rwSample
}

type rwMetadata struct {
	typ  uint64
	name string
	help string
	unit string
}

type rwRequest struct {
	series   []rwSeries
	metadata []rwMetadata
}

// key renders the labels like the text format: name{a="b",c="d"}. The
// labels must be sorted by name; __name__ is taken out as the metric name.
func (s rwSeries) key() string {
	var name string
	var parts []string
	for _, l := range s.labels {
		if l.name == "__name__" {
			name = l.value
			continue
		}
		parts = append(parts, fmt.Sprintf("%s=%q", l.name, l.value))
	}
	if len(parts) == 0 {
		return name
	}
	return name + "{" + strings.Join(parts, ",") + "}"
}

// fields calls fn for every field of the protobuf message b.
func fields(t *testing.T, b []byte, fn func(num protowire.Number, typ protowire.Type, v []byte, n uint64)) {
	t.Helper()
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			t.Fatalf("bad tag: %v", protowire.ParseError(n))
		}
		b = b[n:]
		switch typ {
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				t.Fatalf("bad bytes field %d: %v", num, protowire.ParseError(m))
			}
			fn(num, typ, v, 0)
			b = b[m:]
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				t.Fatalf("bad varint field %d", num)
			}
			fn(num, typ, nil, v)
			b = b[m:]
		case protowire.Fixed64Type:
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				t.Fatalf("bad fixed64 field %d", num)
			}
			fn(num, typ, nil, v)
			b = b[m:]
		default:
			t.Fatalf("unexpected wire type %v for field %d", typ, num)
		}
	}
}

func decodeWriteRequest(t *testing.T, b []byte) rwRequest {
	t.Helper()
	var req rwRequest
	fields(t, b, func(num protowire.Number, _ protowire.Type, v []byte, _ uint64) {
		switch num {
		case 1:
			req.series = append(req.series, decodeSeries(t, v))
		case 3:
			var md rwMetadata
			fields(t, v, func(num protowire.Number, _ protowire.Type, v []byte, n uint64) {
				switch num {
				case 1:
					md.typ = n
				case 2:
					md.name = string(v)
				case 4:
					md.help = string(v)
				case 5:
					md.unit = string(v)
				default:
					t.Errorf("unexpected metadata field %d", num)
				}
			})
			req.metadata = append(req.metadata, md)
		default:
			t.Errorf("unexpected WriteRequest field %d", num)
		}
	})
	return req
}

func decodeSeries(t *testing.T, b []byte) rwSeries {
	t.Helper()
	var s rwSeries
	fields(t, b, func(num protowire.Number, _ protowire.Type, v []byte, _ uint64) {
		switch num {
		case 1:
			var l label
			fields(t, v, func(num protowire.Number, _ protowire.Type, v []byte, _ uint64) {
				switch num {
				case 1:
					l.name = string(v)
				case 2:
					l.value = string(v)
				default:
					t.Errorf("unexpected label field %d", num)
				}
			})
			s.labels = append(s.labels, l)
		case 2:
			var smp rwSample
			fields(t, v, func(num protowire.Number, typ protowire.Type, _ []byte, n uint64) {
				switch {
				case num == 1 && typ == protowire.Fixed64Type:
					smp.value = math.Float64frombits(n)
					smp.bits = n
				case num == 2 && typ == protowire.VarintType:
					smp.ts = int64(n)
				default:
					t.Errorf("unexpected sample field %d (%v)", num, typ)
				}
			})
			s.samples = append(s.samples, smp)
		default:
			t.Errorf("unexpected TimeSeries field %d", num)
		}
	})
	return s
}

// seriesMap indexes the series by key and checks the invariants every
// series must satisfy: sorted unique labels, a __name__, exactly one sample
// at the expected timestamp.
func seriesMap(t *testing.T, req rwRequest, wantTS int64) map[string]float64 {
	t.Helper()
	out := make(map[string]float64, len(req.series))
	for _, s := range req.series {
		k := s.key()
		if !sort.SliceIsSorted(s.labels, func(i, j int) bool { return s.labels[i].name < s.labels[j].name }) {
			t.Errorf("%s: labels are not sorted: %v", k, s.labels)
		}
		for i := 1; i < len(s.labels); i++ {
			if s.labels[i].name == s.labels[i-1].name {
				t.Errorf("%s: duplicate label %q", k, s.labels[i].name)
			}
		}
		if !strings.Contains(fmt.Sprint(s.labels), "__name__") {
			t.Errorf("%s: no __name__ label", k)
		}
		if len(s.samples) != 1 {
			t.Fatalf("%s: %d samples, want 1", k, len(s.samples))
		}
		if s.samples[0].ts != wantTS {
			t.Errorf("%s: timestamp %d, want %d", k, s.samples[0].ts, wantTS)
		}
		if _, dup := out[k]; dup {
			t.Errorf("duplicate series %s", k)
		}
		out[k] = s.samples[0].value
	}
	return out
}

func assertSeries(t *testing.T, got, want map[string]float64) {
	t.Helper()
	for k, v := range want {
		g, ok := got[k]
		switch {
		case !ok:
			t.Errorf("missing series %s", k)
		case g != v && !(math.IsNaN(g) && math.IsNaN(v)):
			t.Errorf("%s = %v, want %v", k, g, v)
		}
	}
	if len(got) != len(want) {
		t.Errorf("got %d series, want %d:\n%v", len(got), len(want), got)
	}
}

// encodeRemoteWrite returns the uncompressed protobuf WriteRequest for mfs.
func encodeRemoteWrite(mfs []*dto.MetricFamily, nowMs int64) ([]byte, error) {
	e := newTrackingEncoder(nowMs)
	if err := e.families(mfs); err != nil {
		return nil, err
	}
	return e.buf, nil
}

// ---------------------------------------------------------------- fixtures

const testNowMs = int64(1_700_000_000_123)

// allTypesRegistry has a counter, a gauge, an untyped metric, a histogram and
// a summary.
func allTypesRegistry(t *testing.T) *prometheus.Registry {
	t.Helper()
	reg := prometheus.NewRegistry()
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rw_requests_total", Help: "Requests."}, []string{"method", "Zone"})
	c.WithLabelValues("GET", "eu").Add(3)
	c.WithLabelValues("POST", "us").Add(5)
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "rw_queue", Help: "Queue.", ConstLabels: prometheus.Labels{"q": "a"}})
	g.Set(-4.5)
	u := prometheus.NewUntypedFunc(prometheus.UntypedOpts{Name: "rw_untyped", Help: "Untyped."}, func() float64 { return 7 })
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "rw_latency", Help: "Latency.", Buckets: []float64{0.5, 10, 1e6},
	}, []string{"path"})
	for _, v := range []float64{0.1, 2, 20} {
		h.WithLabelValues("/x").Observe(v)
	}
	s := prometheus.NewSummary(prometheus.SummaryOpts{
		Name: "rw_size", Help: "Size.", Objectives: map[float64]float64{0.5: 0.05, 0.99: 0.001},
	})
	for _, v := range []float64{1, 2, 3} {
		s.Observe(v)
	}
	reg.MustRegister(c, g, u, h, s)
	return reg
}

// ---------------------------------------------------------------- tests

func TestEncodeRemoteWrite_AllTypes(t *testing.T) {
	mfs, err := allTypesRegistry(t).Gather()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := encodeRemoteWrite(mfs, testNowMs)
	if err != nil {
		t.Fatal(err)
	}
	req := decodeWriteRequest(t, raw)
	assertSeries(t, seriesMap(t, req, testNowMs), map[string]float64{
		// counter: labels sorted by name, the upper-case Zone before __name__
		`rw_requests_total{Zone="eu",method="GET"}`:  3,
		`rw_requests_total{Zone="us",method="POST"}`: 5,
		// gauge with a const label, untyped
		`rw_queue{q="a"}`: -4.5,
		`rw_untyped`:      7,
		// histogram: every bucket plus +Inf, _sum and _count
		`rw_latency_bucket{le="0.5",path="/x"}`:   1,
		`rw_latency_bucket{le="10",path="/x"}`:    2,
		`rw_latency_bucket{le="1e+06",path="/x"}`: 3,
		`rw_latency_bucket{le="+Inf",path="/x"}`:  3,
		`rw_latency_sum{path="/x"}`:               22.1,
		`rw_latency_count{path="/x"}`:             3,
		// summary: quantiles, _sum and _count
		`rw_size{quantile="0.5"}`:  2,
		`rw_size{quantile="0.99"}`: 3,
		`rw_size_sum`:              6,
		`rw_size_count`:            3,
	})

	// the labels of a series are really sorted on the wire, __name__ included
	for _, s := range req.series {
		if s.key() == `rw_requests_total{Zone="eu",method="GET"}` {
			want := []label{{"Zone", "eu"}, {"__name__", "rw_requests_total"}, {"method", "GET"}}
			if fmt.Sprint(s.labels) != fmt.Sprint(want) {
				t.Errorf("labels = %v, want %v", s.labels, want)
			}
		}
	}

	md := map[string]rwMetadata{}
	for _, m := range req.metadata {
		md[m.name] = m
	}
	for name, typ := range map[string]uint64{
		"rw_requests_total": metadataCounter, "rw_queue": metadataGauge, "rw_untyped": metadataUnknown,
		"rw_latency": metadataHistogram, "rw_size": metadataSummary,
	} {
		if m, ok := md[name]; !ok || m.typ != typ || m.help == "" {
			t.Errorf("metadata of %s = %+v, want type %d with help", name, m, typ)
		}
	}
}

func TestEncodeRemoteWrite_EdgeCases(t *testing.T) {
	str := proto.String
	f64 := proto.Float64
	u64 := proto.Uint64
	counter := dto.MetricType_COUNTER
	hist := dto.MetricType_HISTOGRAM
	mfs := []*dto.MetricFamily{
		{
			// explicit timestamp, NaN value, empty label value (omitted)
			Name: str("edge_total"), Type: &counter,
			Metric: []*dto.Metric{{
				Label:       []*dto.LabelPair{{Name: str("empty"), Value: str("")}},
				Counter:     &dto.Counter{Value: f64(math.NaN())},
				TimestampMs: proto.Int64(42),
			}},
		},
		{
			// float counts and an explicit +Inf bucket, no help
			Name: str("edge_hist"), Type: &hist,
			Metric: []*dto.Metric{{Histogram: &dto.Histogram{
				SampleCount:      u64(9),
				SampleCountFloat: f64(2.5),
				SampleSum:        f64(1),
				Bucket: []*dto.Bucket{
					{UpperBound: f64(-1), CumulativeCount: u64(1)},
					{UpperBound: f64(1), CumulativeCountFloat: f64(1.5)},
					{UpperBound: f64(math.Inf(+1)), CumulativeCountFloat: f64(2.5)},
				},
			}}},
		},
	}
	raw, err := encodeRemoteWrite(mfs, testNowMs)
	if err != nil {
		t.Fatal(err)
	}
	req := decodeWriteRequest(t, raw)
	got := map[string]rwSample{}
	for _, s := range req.series {
		got[s.key()] = s.samples[0]
	}
	if s := got[`edge_total`]; !math.IsNaN(s.value) || s.bits == staleNaN || s.ts != 42 {
		t.Errorf("edge_total = %+v, want NaN at 42 (keys %v)", s, got)
	}
	want := map[string]float64{
		`edge_hist_bucket{le="-1"}`:   1,
		`edge_hist_bucket{le="1"}`:    1.5,
		`edge_hist_bucket{le="+Inf"}`: 2.5,
		`edge_hist_sum`:               1,
		`edge_hist_count`:             2.5,
	}
	for k, v := range want {
		if s, ok := got[k]; !ok || s.value != v || s.ts != testNowMs {
			t.Errorf("%s = %+v (present %v), want %v", k, s, ok, v)
		}
	}
	if len(got) != 1+len(want) {
		t.Errorf("series = %v", got)
	}
	if len(req.metadata) != 2 || req.metadata[1].help != "" {
		t.Errorf("metadata = %+v", req.metadata)
	}
}

func TestEncodeRemoteWrite_UnsupportedType(t *testing.T) {
	_, err := encodeRemoteWrite(badFamilyGatherer{}.mustGather(), testNowMs)
	if err == nil || !strings.Contains(err.Error(), `"bad"`) {
		t.Fatalf("err = %v", err)
	}
}

func (g badFamilyGatherer) mustGather() []*dto.MetricFamily {
	mfs, _ := g.Gather()
	return mfs
}

func TestFormatFloat(t *testing.T) {
	for in, want := range map[float64]string{
		0: "0", 1: "1", -1: "-1", 0.25: "0.25", 1e6: "1e+06",
		math.Inf(+1): "+Inf", math.Inf(-1): "-Inf",
	} {
		if got := formatFloat(in); got != want {
			t.Errorf("formatFloat(%v) = %q, want %q", in, got, want)
		}
	}
	if got := formatFloat(math.NaN()); got != "NaN" {
		t.Errorf("formatFloat(NaN) = %q", got)
	}
}

// rwServer records the last remote write request.
type rwServer struct {
	*httptest.Server
	header http.Header
	body   []byte
}

func newRWServer(t *testing.T, code int) *rwServer {
	t.Helper()
	s := &rwServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.header = r.Header.Clone()
		s.body, _ = io.ReadAll(r.Body)
		w.WriteHeader(code)
	}))
	t.Cleanup(s.Close)
	return s
}

func TestPushOnce_RemoteWrite(t *testing.T) {
	srv := newRWServer(t, http.StatusNoContent)
	p := NewVmagentPusher(srv.URL+"/api/v1/write", time.Hour, 2*time.Second, allTypesRegistry(t))
	if p.Format() != FormatText {
		t.Fatalf("default format = %s, want text", p.Format())
	}
	p = NewVmagentPusher(srv.URL+"/api/v1/write", time.Hour, 2*time.Second, allTypesRegistry(t), WithFormat(FormatAuto))
	if p.Format() != FormatRemoteWrite {
		t.Fatalf("auto format for /api/v1/write = %s", p.Format())
	}
	p.now = func() time.Time { return time.UnixMilli(testNowMs) }

	if err := p.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	for h, want := range map[string]string{
		"Content-Type":                      "application/x-protobuf",
		"Content-Encoding":                  "snappy",
		"X-Prometheus-Remote-Write-Version": "0.1.0",
		"User-Agent":                        "metrics-server/" + Version,
	} {
		if got := srv.header.Get(h); got != want {
			t.Errorf("%s = %q, want %q", h, got, want)
		}
	}
	raw, err := snappy.Decode(nil, srv.body)
	if err != nil {
		t.Fatalf("body is not snappy block encoded: %v", err)
	}
	got := seriesMap(t, decodeWriteRequest(t, raw), testNowMs)
	if got[`rw_requests_total{Zone="us",method="POST"}`] != 5 || got[`rw_latency_bucket{le="+Inf",path="/x"}`] != 3 {
		t.Errorf("unexpected series: %v", got)
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("success")); got != 1 {
		t.Errorf("success = %v, want 1", got)
	}
	if n := testutil.CollectAndCount(p.bytes); n != 1 {
		t.Errorf("bytes histogram series = %d", n)
	}
	m := &dto.Metric{}
	if err := p.bytes.Write(m); err != nil {
		t.Fatal(err)
	}
	if got := m.GetHistogram().GetSampleSum(); got != float64(len(srv.body)) {
		t.Errorf("push bytes = %v, want the compressed size %d", got, len(srv.body))
	}
}

func TestPushOnce_TextHeaders(t *testing.T) {
	srv := newRWServer(t, http.StatusOK)
	p := NewVmagentPusher(srv.URL+"/api/v1/write", time.Hour, time.Second, registryWithCounter(t), WithFormat(FormatText))
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	// Text pushes keep Go's default User-Agent, as before remote write support.
	if srv.header.Get("Content-Type") != "text/plain" || srv.header.Get("Content-Encoding") != "" ||
		srv.header.Get("X-Prometheus-Remote-Write-Version") != "" || !strings.HasPrefix(srv.header.Get("User-Agent"), "Go-http-client/") {
		t.Errorf("headers = %v", srv.header)
	}
	if !strings.Contains(string(srv.body), `test_events_total{kind="ok"} 3`) {
		t.Errorf("body = %s", srv.body)
	}
}

func TestPushOnce_RemoteWriteStatusClasses(t *testing.T) {
	for code, label := range map[int]string{200: "success", 204: "success", 304: "error_3xx", 400: "error_4xx", 429: "error_4xx", 500: "error_5xx"} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			srv := newRWServer(t, code)
			p := NewVmagentPusher(srv.URL, time.Hour, time.Second, registryWithCounter(t), WithFormat(FormatRemoteWrite))
			p.retryBackoff = time.Millisecond
			err := p.Flush()
			if (err != nil) != (label != "success") {
				t.Errorf("err = %v", err)
			}
			if got := testutil.ToFloat64(p.pushes.WithLabelValues(label)); got != 1 {
				t.Errorf("%s = %v, want 1", label, got)
			}
		})
	}
}

func TestPushOnce_RemoteWriteEncodeError(t *testing.T) {
	p := NewVmagentPusher("http://127.0.0.1:1", time.Hour, time.Second, badFamilyGatherer{}, WithFormat(FormatRemoteWrite))
	if err := p.Flush(); err == nil || !strings.Contains(err.Error(), "encode failed") {
		t.Fatalf("err = %v", err)
	}
	if got := testutil.ToFloat64(p.pushes.WithLabelValues("error_encode")); got != 1 {
		t.Errorf("error_encode = %v", got)
	}
}

func TestParseFormat(t *testing.T) {
	for _, f := range Formats {
		got, err := ParseFormat(string(f))
		if err != nil || got != f {
			t.Errorf("ParseFormat(%q) = %q, %v", f, got, err)
		}
	}
	for _, bad := range []string{"", "Text", "protobuf", "remote_write"} {
		if _, err := ParseFormat(bad); err == nil || !strings.Contains(err.Error(), "auto, text, remote-write") {
			t.Errorf("ParseFormat(%q) err = %v", bad, err)
		}
	}
}

func TestResolveFormat(t *testing.T) {
	tests := []struct {
		format Format
		url    string
		want   Format
	}{
		{FormatAuto, "http://prometheus:9090/api/v1/write", FormatRemoteWrite},
		{FormatAuto, "http://prometheus:9090/api/v1/write/", FormatRemoteWrite},
		{FormatAuto, "https://vm:8428/prometheus/api/v1/write?extra_label=a=b", FormatRemoteWrite},
		{FormatAuto, "http://vminsert:8480/insert/0/prometheus/api/v1/write", FormatRemoteWrite},
		{FormatAuto, "http://mimir:8080/api/v1/push", FormatRemoteWrite},
		{FormatAuto, "http://thanos-receive:19291/api/v1/receive", FormatRemoteWrite},
		{FormatAuto, "https://prometheus-prod.grafana.net/api/prom/push", FormatRemoteWrite},
		{FormatAuto, "http://vmagent:8429/api/v1/import/prometheus", FormatText},
		{FormatAuto, "http://pushgateway:9091/metrics/job/cron", FormatText},
		{FormatAuto, "http://pushgateway:9091/metrics/job/api/v1/write-ahead", FormatText},
		{FormatAuto, "http://pushgateway:9091/metrics/job/api/v1/push", FormatText},
		{FormatAuto, "http://pushgateway:9091/metrics/job/cron/instance/api/v1/write", FormatText},
		{FormatAuto, "http://gw/prefix/metrics/job/x/api/prom/push/", FormatText},
		{FormatAuto, "http://mimir:8080/metrics/jobs/api/v1/push", FormatRemoteWrite},
		{FormatAuto, "http://host/api/v1/writer", FormatText},
		{FormatAuto, "http://[::1", FormatText},
		{FormatAuto, "", FormatText},
		{FormatText, "http://prometheus:9090/api/v1/write", FormatText},
		{FormatRemoteWrite, "http://vmagent:8429/api/v1/import/prometheus", FormatRemoteWrite},
	}
	for _, tc := range tests {
		if got := ResolveFormat(tc.format, tc.url); got != tc.want {
			t.Errorf("ResolveFormat(%s, %q) = %s, want %s", tc.format, tc.url, got, tc.want)
		}
	}
}
