package metric

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestMetricUnmarshal(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    Metric
		wantErr bool
	}{
		{"counter", `{"name":"a","labels":{"k":"v"},"op":"inc","value":1.5,"help":"h"}`,
			Metric{Name: "a", Labels: map[string]string{"k": "v"}, Operation: "inc", Value: 1.5, Help: "h"}, false},
		{"all bucket fields", `{"name":"h","op":"obs","value":2,"buckets":5,"bucket_custom":[1,2],"bucket_width":3,"bucket_factor":2,"bucket_min":1,"bucket_max":8,"bucket_start":4}`,
			Metric{Name: "h", Operation: "obs", Value: 2, Buckets: 5, CustomBuckets: []float64{1, 2}, Width: 3, Factor: 2, Min: 1, Max: 8, Start: 4}, false},
		{"unknown fields ignored", `{"name":"a","extra":true}`, Metric{Name: "a"}, false},
		{"empty object", `{}`, Metric{}, false},
		{"bad type", `{"name":1}`, Metric{}, true},
		{"bad json", `{`, Metric{}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got Metric
			err := json.Unmarshal([]byte(tc.in), &got)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v", err)
			}
			if !tc.wantErr && !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestMetricMarshalOmitsEmpty(t *testing.T) {
	b, err := json.Marshal(Metric{Name: "a", Value: 1})
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"name":"a","value":1}` {
		t.Errorf("got %s", b)
	}
}

func TestMetricRoundTrip(t *testing.T) {
	in := Metric{Name: "a", Labels: map[string]string{"x": "y"}, Operation: "obs", Help: "h", Buckets: 3,
		CustomBuckets: []float64{1, 2}, Width: 1, Factor: 2, Min: 1, Max: 3, Start: 1, Value: 9}
	b, _ := json.Marshal(in)
	var out Metric
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Errorf("round trip mismatch: %+v vs %+v", in, out)
	}
}
