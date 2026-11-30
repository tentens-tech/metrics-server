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
//	message MetricMetadata { MetricType type = 1; string metric_family_name = 2; string help = 4; }
//
// See https://prometheus.io/docs/specs/prw/remote_write_spec/.

import (
	"fmt"
	"math"
	"sort"
	"strconv"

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
)

// MetricMetadata.MetricType values.
const (
	metadataUnknown   = 0
	metadataCounter   = 1
	metadataGauge     = 2
	metadataHistogram = 3
	metadataSummary   = 5
)

type label struct{ name, value string }

// rwEncoder appends remote write messages to buf. series and msg are scratch
// buffers for the nested messages, reused between series.
type rwEncoder struct {
	buf    []byte
	series []byte
	msg    []byte
	labels []label
	ts     int64
}

// encodeRemoteWrite returns the uncompressed protobuf WriteRequest for mfs.
// Samples carry the timestamp of the metric when it has one and nowMs
// otherwise.
func encodeRemoteWrite(mfs []*dto.MetricFamily, nowMs int64) ([]byte, error) {
	e := &rwEncoder{}
	for _, mf := range mfs {
		if err := e.family(mf, nowMs); err != nil {
			return nil, err
		}
	}
	return e.buf, nil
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

	e.metadata(mdType, name, mf.GetHelp())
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
// (le or quantile), sorted by name as the specification requires.
func (e *rwEncoder) sample(name string, m *dto.Metric, extraName, extraValue string, v float64) {
	e.labels = append(e.labels[:0], label{"__name__", name})
	for _, lp := range m.GetLabel() {
		e.labels = append(e.labels, label{lp.GetName(), lp.GetValue()})
	}
	if extraName != "" {
		e.labels = append(e.labels, label{extraName, extraValue})
	}
	sort.Slice(e.labels, func(i, j int) bool { return e.labels[i].name < e.labels[j].name })

	s := e.series[:0]
	for _, l := range e.labels {
		msg := appendString(e.msg[:0], fieldLabelName, l.name)
		msg = appendString(msg, fieldLabelValue, l.value)
		s = protowire.AppendTag(s, fieldTimeSeriesLabels, protowire.BytesType)
		s = protowire.AppendBytes(s, msg)
		e.msg = msg
	}
	msg := protowire.AppendTag(e.msg[:0], fieldSampleValue, protowire.Fixed64Type)
	msg = protowire.AppendFixed64(msg, math.Float64bits(v))
	msg = protowire.AppendTag(msg, fieldSampleTimestamp, protowire.VarintType)
	msg = protowire.AppendVarint(msg, uint64(e.ts)) // #nosec G115 -- two's complement is the protobuf int64 encoding
	s = protowire.AppendTag(s, fieldTimeSeriesSamples, protowire.BytesType)
	s = protowire.AppendBytes(s, msg)
	e.msg = msg
	e.series = s

	e.buf = protowire.AppendTag(e.buf, fieldWriteRequestTimeseries, protowire.BytesType)
	e.buf = protowire.AppendBytes(e.buf, s)
}

func (e *rwEncoder) metadata(typ uint64, name, help string) {
	var md []byte
	if typ != 0 {
		md = protowire.AppendTag(md, fieldMetadataType, protowire.VarintType)
		md = protowire.AppendVarint(md, typ)
	}
	md = appendString(md, fieldMetadataFamilyName, name)
	md = appendString(md, fieldMetadataHelp, help)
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
