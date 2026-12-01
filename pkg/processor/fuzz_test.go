package processor

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// Fuzz tests for the input clients control: the byte stream on the socket
// and the JSON events in it. Run one with, for example:
//
//	go test -run '^$' -fuzz FuzzJsonExtractor -fuzztime 30s ./pkg/processor

func FuzzJsonExtractor(f *testing.F) {
	for _, s := range []string{
		`{"name":"a","op":"inc","value":1}`,
		"{\"a\":1}\n{\"b\":\"}\"}",
		`{"a":"\"{"}{}`,
		"{{{\n}}}",
		`}{"x":{"y":{}}}`,
		`"{}"{}`,
	} {
		f.Add(s)
	}
	app := &App{}
	f.Fuzz(func(t *testing.T, data string) {
		prevEnd := 0
		for _, p := range app.JsonExtractor(data) {
			start, end := p[0], p[1]
			if start < prevEnd || end <= start || end > len(data) {
				t.Fatalf("bad position %v after end %d in %q", p, prevEnd, data)
			}
			if data[start] != '{' || data[end-1] != '}' {
				t.Fatalf("object %q does not start with { and end with }", data[start:end])
			}
			if strings.IndexByte(data[start:end], '\n') >= 0 {
				t.Fatalf("object %q spans a newline", data[start:end])
			}
			prevEnd = end
		}
	})
}

func FuzzProcessEvent(f *testing.F) {
	for _, s := range []string{
		`{"name":"c_total","op":"inc","value":1,"labels":{"a":"1"}}`,
		`{"name":"g","op":"set","value":-2.5,"help":"Gauge."}`,
		`{"name":"h","op":"obs","value":3,"bucket_min":1,"bucket_max":100,"buckets":5}`,
		`{"name":"h2","op":"obs","value":3,"bucket_factor":2,"buckets":10}`,
		`{"name":"h3","op":"obs","value":3,"bucket_custom":[1,2,3]}`,
		`{"name":"h4","op":"obs","value":3,"bucket_start":0,"bucket_width":-1}`,
		`{"name":"x","op":"del","labels":null}`,
		`{"name":"","op":"inc","value":1,"labels":{"":"v"}}`,
		`{"name":"c_total","op":"set","value":1,"labels":{"b":"2"}}`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, data string) {
		app, _ := newTestApp(t)
		// Twice, so that the second event goes through the stored collector.
		for range 2 {
			m, err := parseMetric(data)
			if err != nil {
				return
			}
			app.processMetric(m)
		}
		if n := testutil.ToFloat64(app.droppedEvents.WithLabelValues(DropPanic)); n != 0 {
			t.Fatalf("event %q panicked", data)
		}
	})
}

func FuzzParseExtraLabels(f *testing.F) {
	for _, s := range []string{"a:1,b:2", "endpoint:host:8429", " a : 1 , b:2", ",,:x,k", "k:"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		dst := map[string]string{}
		parseExtraLabels(s, dst)
		for k, v := range dst {
			if k == "" || k != strings.TrimSpace(k) || v != strings.TrimSpace(v) {
				t.Fatalf("parseExtraLabels(%q) gave %q:%q", s, k, v)
			}
		}
	})
}
