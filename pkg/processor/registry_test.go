package processor

import (
	"reflect"
	"testing"
)

func TestLabelKV(t *testing.T) {
	tests := []struct {
		name    string
		kv      LabelKV
		wantMap map[string]string
		wantLVI string
		wantLI  string
	}{
		{"empty", LabelKV{}, map[string]string{}, "m-[]", "m-[]"},
		{"pairs", LabelKV{"a", "1", "b", "2"}, map[string]string{"a": "1", "b": "2"}, "m-[a 1 b 2]", "m-[a b]"},
		{"dangling key ignored", LabelKV{"a", "1", "b"}, map[string]string{"a": "1"}, "m-[a 1 b]", "m-[a]"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.kv.ToMap(); !reflect.DeepEqual(got, tc.wantMap) {
				t.Errorf("ToMap = %v, want %v", got, tc.wantMap)
			}
			if got := tc.kv.ToLVI("m"); got != tc.wantLVI {
				t.Errorf("ToLVI = %q, want %q", got, tc.wantLVI)
			}
			if got := tc.kv.ToLI("m"); got != tc.wantLI {
				t.Errorf("ToLI = %q, want %q", got, tc.wantLI)
			}
		})
	}
}

func TestLabelKV_NilReceiver(t *testing.T) {
	var kv *LabelKV
	if kv.ToMap() != nil || kv.ToLVI("m") != "" || kv.ToLI("m") != "" {
		t.Error("nil receiver should yield zero values")
	}
}

func TestMemAlloc(t *testing.T) {
	if got := memAlloc(); got == "" {
		t.Error("memAlloc returned empty string")
	}
}
