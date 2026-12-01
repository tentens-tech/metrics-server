package pusher

import (
	"math"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

// FuzzEncodeRemoteWrite feeds arbitrary names, labels, help texts and values
// to the remote write encoder and checks that the result decodes and keeps
// the series invariants: sorted unique labels, a __name__, one sample.
//
//	go test -run '^$' -fuzz FuzzEncodeRemoteWrite -fuzztime 30s ./pkg/pusher
func FuzzEncodeRemoteWrite(f *testing.F) {
	f.Add("rw_total", "method", "GET", "zone", "eu", "Requests.", 3.0)
	f.Add("rw_gauge", "__name__", "x", "a", "", "", math.NaN())
	f.Add("bad name", "9bad", "v", "ok", "\xff", "help\n", math.Inf(-1))
	f.Add("dup", "a", "1", "a", "2", "Dup.", math.Copysign(0, -1))
	f.Fuzz(func(t *testing.T, name, l1, v1, l2, v2, help string, value float64) {
		counter := dto.MetricType_COUNTER
		gauge := dto.MetricType_GAUGE
		hist := dto.MetricType_HISTOGRAM
		labels := []*dto.LabelPair{
			{Name: proto.String(l1), Value: proto.String(v1)},
			{Name: proto.String(l2), Value: proto.String(v2)},
		}
		mfs := []*dto.MetricFamily{
			{
				Name: proto.String(name), Help: proto.String(help), Type: &counter,
				Metric: []*dto.Metric{{Label: labels, Counter: &dto.Counter{Value: proto.Float64(value)}}},
			},
			{
				Name: proto.String(name + "_g"), Type: &gauge,
				Metric: []*dto.Metric{{Label: labels, Gauge: &dto.Gauge{Value: proto.Float64(value)}}},
			},
			{
				Name: proto.String(name + "_h"), Type: &hist,
				Metric: []*dto.Metric{{Label: labels, Histogram: &dto.Histogram{
					SampleCount: proto.Uint64(1),
					SampleSum:   proto.Float64(value),
					Bucket:      []*dto.Bucket{{UpperBound: proto.Float64(value), CumulativeCount: proto.Uint64(1)}},
				}}},
			},
		}
		b, err := encodeRemoteWrite(mfs, testNowMs)
		if err != nil {
			return
		}
		seriesMap(t, decodeWriteRequest(t, b), testNowMs)
	})
}
