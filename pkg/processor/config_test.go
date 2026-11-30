package processor

import (
	"flag"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/pusher"
)

func parse(t *testing.T, args ...string) error {
	t.Helper()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return ParseFlags(fs, args)
}

func TestParseFlags_Defaults(t *testing.T) {
	resetGlobals(t)
	if err := parse(t); err != nil {
		t.Fatal(err)
	}
	if debug || metricCleanUp || pushMode {
		t.Error("boolean flags should default to false")
	}
	if socket != ":9099" || uds != "./metric-server.sock" || udsPool != "" {
		t.Errorf("socket/uds defaults wrong: %q %q %q", socket, uds, udsPool)
	}
	if udsMode != 0o777 || !udsModeParsed {
		t.Errorf("udsMode = %o (parsed %v), want 0777", udsMode, udsModeParsed)
	}
	if vmagentPushInterval != 15*time.Second || vmagentPushTimeout != 5*time.Second {
		t.Error("push durations wrong")
	}
	if vmagentURL != "http://vmagent-vmagent.monitoring.svc.cluster.local:8429/api/v1/import/prometheus" {
		t.Errorf("vmagent-url default changed: %q", vmagentURL)
	}
	if pushFormat != pusher.FormatAuto {
		t.Errorf("push-format default = %q, want auto", pushFormat)
	}
	if metricTTL != 24*time.Hour || shutdownDelay != 0 {
		t.Error("ttl/shutdown defaults wrong")
	}
	if len(extraLabels) != 0 {
		t.Errorf("extraLabels = %v", extraLabels)
	}
	if log.GetLevel() != log.InfoLevel {
		t.Error("log level should be info")
	}
}

func TestParseFlags_AllFlags(t *testing.T) {
	resetGlobals(t)
	err := parse(t,
		"-debug", "-metric-clean-up", "-socket=:1234", "-uds=/tmp/a.sock", "-uds-pool=/tmp/b,/tmp/c",
		"-uds-mode=0660", "-remote=yes", "-vmagent-url=http://x/y", "-vmagent-push-interval=2s",
		"-vmagent-push-timeout=3s", "-pyroscope-url=http://p", "-shutdown-delay=4s", "-metric-ttl=5m",
		"-push-format=remote-write")
	if err != nil {
		t.Fatal(err)
	}
	if !debug || !metricCleanUp || !pushMode || socket != ":1234" || uds != "/tmp/a.sock" ||
		udsPool != "/tmp/b,/tmp/c" || udsMode != 0o660 || vmagentURL != "http://x/y" ||
		vmagentPushInterval != 2*time.Second || vmagentPushTimeout != 3*time.Second ||
		pyroscopeURL != "http://p" || shutdownDelay != 4*time.Second || metricTTL != 5*time.Minute ||
		pushFormat != pusher.FormatRemoteWrite {
		t.Error("flag values not applied")
	}
	if log.GetLevel() != log.DebugLevel {
		t.Error("-debug should enable debug level")
	}
}

func TestParseFlags_Errors(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{"unknown flag", []string{"-nope"}},
		{"bad duration", []string{"-metric-ttl=abc"}},
		{"bad uds mode text", []string{"-uds-mode=zz"}},
		{"uds mode not octal", []string{"-uds-mode=999"}},
		{"uds mode above 0777", []string{"-uds-mode=1777"}},
		{"unknown push format", []string{"-push-format=protobuf"}},
		{"empty push format", []string{"-push-format="}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			if err := parse(t, tc.args...); err == nil {
				t.Error("expected error")
			}
		})
	}
}

func TestParseFlags_UDSModeZeroIsAppliedExactly(t *testing.T) {
	resetGlobals(t)
	if err := parse(t, "-uds-mode=0000"); err != nil {
		t.Fatal(err)
	}
	if effectiveUDSMode() != 0 {
		t.Errorf("mode 0000 must not fall back to 0777, got %o", effectiveUDSMode())
	}
}

func TestParseFlags_RepeatedCallsWithFreshFlagSets(t *testing.T) {
	resetGlobals(t)
	for i := 0; i < 3; i++ {
		if err := parse(t, "-remote=x"); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if !pushMode {
		t.Error("pushMode should be on")
	}
}

func TestParseFlags_PushModeToggle(t *testing.T) {
	tests := []struct {
		args []string
		want bool
	}{
		{nil, false},
		{[]string{"-remote="}, false},
		{[]string{"-remote=anything"}, true},
	}
	for _, tc := range tests {
		resetGlobals(t)
		if err := parse(t, tc.args...); err != nil {
			t.Fatal(err)
		}
		if pushMode != tc.want {
			t.Errorf("args %v: pushMode = %v, want %v", tc.args, pushMode, tc.want)
		}
	}
}

func TestParseExtraLabels(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want map[string]string
	}{
		{"single", "a:1", map[string]string{"a": "1"}},
		{"multiple", "a:1,b:2", map[string]string{"a": "1", "b": "2"}},
		// Behaviour change: the value keeps everything after the FIRST colon.
		// Upstream truncated it ("endpoint:host:8429" -> "host").
		{"value with colon keeps remainder", "endpoint:host:8429", map[string]string{"endpoint": "host:8429"}},
		{"entry without colon is skipped", "a:1,broken,b:2", map[string]string{"a": "1", "b": "2"}},
		{"empty key is skipped", ":v,a:1", map[string]string{"a": "1"}},
		{"empty value allowed", "a:", map[string]string{"a": ""}},
		{"later duplicate wins", "a:1,a:2", map[string]string{"a": "2"}},
		{"spaces around keys and values are trimmed", " a : 1 , b:2 ", map[string]string{"a": "1", "b": "2"}},
		{"blank key after trim is skipped", "  :v,a:1", map[string]string{"a": "1"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := map[string]string{}
			parseExtraLabels(tc.in, got)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestParseFlags_ExtraLabelsFlagAndFile(t *testing.T) {
	resetGlobals(t)
	path := filepath.Join(t.TempDir(), "labels.properties")
	content := "# comment\nteam=\"core\"\n  pod = p-1 \n=nokey\nnoequals\nshared=fromfile\nlast=value-no-newline"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := parse(t, "-extra-labels-file-path="+path, "-extra-labels=shared:fromflag,env:prod"); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"team": "core", "pod": "p-1", "shared": "fromflag", "last": "value-no-newline", "env": "prod"}
	if !reflect.DeepEqual(extraLabels, want) {
		t.Errorf("extraLabels = %v, want %v", extraLabels, want)
	}
}

func TestParseFlags_MissingLabelsFileDoesNotHang(t *testing.T) {
	resetGlobals(t)
	hook := captureLogs(t)
	done := make(chan error, 1)
	go func() { done <- parse(t, "-extra-labels-file-path=/nonexistent/labels") }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ParseFlags hung on a missing labels file")
	}
	if !hasLog(hook, log.ErrorLevel, "Cannot read the labels file") {
		t.Error("expected error log")
	}
}

func TestLoadLabelsFile_Errors(t *testing.T) {
	if err := loadLabelsFile(t.TempDir(), map[string]string{}); err == nil {
		t.Error("reading a directory should fail")
	}
}

func TestParseFlags_PushFormatError(t *testing.T) {
	resetGlobals(t)
	err := parse(t, "-push-format=json")
	if err == nil || !strings.Contains(err.Error(), "-push-format") ||
		!strings.Contains(err.Error(), "auto, text, remote-write") {
		t.Errorf("err = %v, want a message naming the flag and the valid values", err)
	}
}
