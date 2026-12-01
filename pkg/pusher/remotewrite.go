package pusher

// Prometheus remote write 1.0 encoder.
//
// The WriteRequest is encoded by hand with protowire instead of importing the
// generated types of github.com/prometheus/prometheus, which would pull the
// whole Prometheus module into the build. The messages, from
// prometheus/prompb/{remote,types}.proto:
//
//	message WriteRequest   { repeated TimeSeries timeseries = 1; repeated MetricMetadata metadata = 3; }
//	message TimeSeries     { repeated Label labels = 1; repeated Sample samples = 2; }
//	message Label          { string name = 1; string value = 2; }
//	message Sample         { double value = 1; int64 timestamp = 2; }
//	message MetricMetadata { MetricType type = 1; string metric_family_name = 2; string help = 4; string unit = 5; }
//
// See https://prometheus.io/docs/specs/prw/remote_write_spec/. Labels follow
// its rules: label names match [a-zA-Z_][a-zA-Z0-9_]*, values are valid
// UTF-8, names are unique and sorted, and empty values are omitted (an empty
// label value is the same as an absent label). Series that disappear between
// pushes get a stale marker.

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"unicode/utf8"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protowire"
)

// Remote write 1.0 HTTP headers.
const (
	remoteWriteContentType = "application/x-protobuf"
	remoteWriteEncoding    = "snappy"
	remoteWriteVersion     = "0.1.0"
)

// Field numbers of the remote write messages.
const (
	fieldWriteRequestTimeseries protowire.Number = 1
	fieldWriteRequestMetadata   protowire.Number = 3

	fieldTimeSeriesLabels  protowire.Number = 1
	fieldTimeSeriesSamples protowire.Number = 2

	fieldLabelName  protowire.Number = 1
	fieldLabelValue protowire.Number = 2

	fieldSampleValue     protowire.Number = 1
	fieldSampleTimestamp protowire.Number = 2

	fieldMetadataType       protowire.Number = 1
	fieldMetadataFamilyName protowire.Number = 2
	fieldMetadataHelp       protowire.Number = 4
	fieldMetadataUnit       protowire.Number = 5
)

// staleNaN is the Prometheus stale marker: a NaN with this exact bit pattern
// marks a series as gone, see the "Stale Markers" section of the remote write
// specification. It differs from math.NaN(), which receivers store as a
// regular value.
const staleNaN uint64 = 0x7ff0000000000002

// MetricMetadata.MetricType values.
const (
	metadataUnknown   = 0
	metadataCounter   = 1
	metadataGauge     = 2
	metadataHistogram = 3
	metadataSummary   = 5
)

type label struct{ name, value string }

// seriesSet holds the encoded labels of series, see rwEncoder.keys.
type seriesSet map[string]struct{}

// labelDrops counts the labels left out of a WriteRequest because the remote
// write specification does not allow them. Empty values are not counted:
// they mean "no label" and are dropped silently.
type labelDrops struct {
	invalidName  int // name does not match [a-zA-Z_][a-zA-Z0-9_]*
	invalidValue int // value is not valid UTF-8
	duplicate    int // name repeats __name__, a generated le/quantile or another label
	example      string
	// series counts samples left out because, with labels dropped, their
	// series equals one already in the request.
	series int
}

func (d labelDrops) total() int { return d.invalidName + d.invalidValue + d.duplicate }

func (d *labelDrops) note(kind *int, name string) {
	*kind++
	if d.example == "" {
		d.example = name
	}
}

// rwEncoder appends remote write messages to buf. series and msg are scratch
// buffers for the nested messages, reused between series.
type rwEncoder struct {
	buf    []byte
	series []byte
	msg    []byte
	labels []label
	ts     int64
	nowMs  int64
	// keys holds the encoded Label fields of every series written, the
	// identity of the series.
	keys  seriesSet
	drops labelDrops
}

// newTrackingEncoder returns an encoder for a WriteRequest whose samples
// carry the timestamp of their metric when it has one and nowMs otherwise.
// It records the series it writes in keys, for stale markers.
func newTrackingEncoder(nowMs int64) *rwEncoder {
	return &rwEncoder{nowMs: nowMs, keys: seriesSet{}}
}

func (e *rwEncoder) families(mfs []*dto.MetricFamily) error {
	for _, mf := range mfs {
		if err := e.family(mf, e.nowMs); err != nil {
			return err
		}
	}
	return nil
}

// staleMarkers appends a stale marker at nowMs for every series of prev that
// was not written by this encoder. It must be called after families. The
// markers are sorted, so the output is deterministic.
func (e *rwEncoder) staleMarkers(prev seriesSet) int {
	var gone []string
	for k := range prev {
		if _, ok := e.keys[k]; !ok {
			gone = append(gone, k)
		}
	}
	sort.Strings(gone)
	for _, k := range gone {
		e.appendSeries(append(e.series[:0], k...), staleNaN, e.nowMs)
	}
	return len(gone)
}

func (e *rwEncoder) family(mf *dto.MetricFamily, nowMs int64) error {
	name := mf.GetName()
	var mdType uint64
	switch mf.GetType() {
	case dto.MetricType_COUNTER:
		mdType = metadataCounter
	case dto.MetricType_GAUGE:
		mdType = metadataGauge
	case dto.MetricType_UNTYPED:
		mdType = metadataUnknown
	case dto.MetricType_HISTOGRAM:
		mdType = metadataHistogram
	case dto.MetricType_SUMMARY:
		mdType = metadataSummary
	default:
		return fmt.Errorf("metric family %q: unsupported type %v", name, mf.GetType())
	}

	for _, m := range mf.GetMetric() {
		e.ts = nowMs
		if m.TimestampMs != nil {
			e.ts = m.GetTimestampMs()
		}
		switch mf.GetType() {
		case dto.MetricType_COUNTER:
			e.sample(name, m, "", "", m.GetCounter().GetValue())
		case dto.MetricType_GAUGE:
			e.sample(name, m, "", "", m.GetGauge().GetValue())
		case dto.MetricType_UNTYPED:
			e.sample(name, m, "", "", m.GetUntyped().GetValue())
		case dto.MetricType_HISTOGRAM:
			e.histogram(name, m)
		case dto.MetricType_SUMMARY:
			e.summary(name, m)
		}
	}

	e.metadata(mdType, name, mf.GetHelp(), mf.GetUnit())
	return nil
}

func (e *rwEncoder) histogram(name string, m *dto.Metric) {
	h := m.GetHistogram()
	count := float64(h.GetSampleCount())
	if h.SampleCountFloat != nil {
		count = h.GetSampleCountFloat()
	}
	hasInf := false
	for _, b := range h.GetBucket() {
		v := float64(b.GetCumulativeCount())
		if b.CumulativeCountFloat != nil {
			v = b.GetCumulativeCountFloat()
		}
		if math.IsInf(b.GetUpperBound(), +1) {
			hasInf = true
		}
		e.sample(name+"_bucket", m, "le", formatFloat(b.GetUpperBound()), v)
	}
	if !hasInf {
		e.sample(name+"_bucket", m, "le", "+Inf", count)
	}
	e.sample(name+"_sum", m, "", "", h.GetSampleSum())
	e.sample(name+"_count", m, "", "", count)
}

func (e *rwEncoder) summary(name string, m *dto.Metric) {
	s := m.GetSummary()
	for _, q := range s.GetQuantile() {
		e.sample(name, m, "quantile", formatFloat(q.GetQuantile()), q.GetValue())
	}
	e.sample(name+"_sum", m, "", "", s.GetSampleSum())
	e.sample(name+"_count", m, "", "", float64(s.GetSampleCount()))
}

// sample appends a TimeSeries with one sample. The series labels are the
// labels of m, __name__=name and, when extraName is set, extraName=extraValue
// (le or quantile), sorted by name as the specification requires. Labels of
// m with an empty value are omitted; labels with an invalid name or value,
// or whose name is already taken, are dropped and counted in e.drops. The
// generated __name__ and extraName always win.
func (e *rwEncoder) sample(name string, m *dto.Metric, extraName, extraValue string, v float64) {
	e.labels = append(e.labels[:0], label{"__name__", name})
	if extraName != "" {
		e.labels = append(e.labels, label{extraName, extraValue})
	}
	generated := len(e.labels)
	for _, lp := range m.GetLabel() {
		ln, lv := lp.GetName(), lp.GetValue()
		switch {
		case lv == "":
			continue
		case !validLabelName(ln):
			e.drops.note(&e.drops.invalidName, ln)
			continue
		case !utf8.ValidString(lv):
			e.drops.note(&e.drops.invalidValue, ln)
			continue
		case ln == "__name__" || ln == extraName:
			e.drops.note(&e.drops.duplicate, ln)
			continue
		}
		e.labels = append(e.labels, label{ln, lv})
	}
	// Stable, so of two labels of m with the same name the first one stays.
	user := e.labels[generated:]
	sort.SliceStable(user, func(i, j int) bool { return user[i].name < user[j].name })
	n := generated
	for i, l := range user {
		if i > 0 && l.name == user[i-1].name {
			e.drops.note(&e.drops.duplicate, l.name)
			continue
		}
		e.labels[n] = l
		n++
	}
	e.labels = e.labels[:n]
	sort.Slice(e.labels, func(i, j int) bool { return e.labels[i].name < e.labels[j].name })

	s := e.series[:0]
	for _, l := range e.labels {
		msg := appendString(e.msg[:0], fieldLabelName, l.name)
		msg = appendString(msg, fieldLabelValue, l.value)
		s = protowire.AppendTag(s, fieldTimeSeriesLabels, protowire.BytesType)
		s = protowire.AppendBytes(s, msg)
		e.msg = msg
	}
	if _, dup := e.keys[string(s)]; dup {
		// Only possible after dropping labels: two samples of one series at
		// the same timestamp would make the receiver reject the request.
		e.drops.series++
		e.series = s
		return
	}
	e.keys[string(s)] = struct{}{}
	e.appendSeries(s, math.Float64bits(v), e.ts)
}

// appendSeries completes the TimeSeries s, which holds its encoded labels,
// with one sample and appends it to the WriteRequest.
func (e *rwEncoder) appendSeries(s []byte, bits uint64, ts int64) {
	msg := protowire.AppendTag(e.msg[:0], fieldSampleValue, protowire.Fixed64Type)
	msg = protowire.AppendFixed64(msg, bits)
	msg = protowire.AppendTag(msg, fieldSampleTimestamp, protowire.VarintType)
	msg = protowire.AppendVarint(msg, uint64(ts)) // #nosec G115 -- two's complement is the protobuf int64 encoding
	s = protowire.AppendTag(s, fieldTimeSeriesSamples, protowire.BytesType)
	s = protowire.AppendBytes(s, msg)
	e.msg = msg
	e.series = s

	e.buf = protowire.AppendTag(e.buf, fieldWriteRequestTimeseries, protowire.BytesType)
	e.buf = protowire.AppendBytes(e.buf, s)
}

// validLabelName reports whether name matches [a-zA-Z_][a-zA-Z0-9_]*, the
// label name syntax of remote write 1.0.
func validLabelName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (i > 0 && c >= '0' && c <= '9') {
			continue
		}
		return false
	}
	return true
}

func (e *rwEncoder) metadata(typ uint64, name, help, unit string) {
	var md []byte
	if typ != 0 {
		md = protowire.AppendTag(md, fieldMetadataType, protowire.VarintType)
		md = protowire.AppendVarint(md, typ)
	}
	md = appendString(md, fieldMetadataFamilyName, name)
	md = appendString(md, fieldMetadataHelp, help)
	md = appendString(md, fieldMetadataUnit, unit)
	e.buf = protowire.AppendTag(e.buf, fieldWriteRequestMetadata, protowire.BytesType)
	e.buf = protowire.AppendBytes(e.buf, md)
}

// appendString appends a string field, omitting it when empty (proto3
// default).
func appendString(b []byte, num protowire.Number, s string) []byte {
	if s == "" {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendString(b, s)
}

// formatFloat formats an le or quantile label value like the text exposition
// format does, so both push formats produce the same series.
func formatFloat(f float64) string {
	switch {
	case math.IsInf(f, +1):
		return "+Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	case math.IsNaN(f):
		return "NaN"
	default:
		return strconv.FormatFloat(f, 'g', -1, 64)
	}
}
