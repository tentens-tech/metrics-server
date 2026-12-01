package processor

import (
	"net"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
)

func TestJsonExtractor_Cases(t *testing.T) {
	app := &App{}
	tests := []struct {
		name  string
		input string
		want  [][]int
	}{
		{"empty", "", [][]int{}},
		{"no braces", "hello", [][]int{}},
		{"single", `{"a":1}`, [][]int{{0, 7}}},
		{"leading garbage", `xx{"a":1}`, [][]int{{2, 9}}},
		{"nested", `{"a":{"b":{}}}`, [][]int{{0, 14}}},
		{"brace inside string", `{"a":"}{"}`, [][]int{{0, 10}}},
		{"escaped quote inside string", `{"a":"\"}"}{"b":1}`, [][]int{{0, 11}, {11, 18}}},
		{"stray close brace ignored", `}{"a":1}`, [][]int{{1, 8}}},
		{"newline discards partial object", "{\"a\":\n{\"b\":1}", [][]int{{6, 13}}},
		{"newline resets open string", "{\"a\":\"x\n{\"b\":1}", [][]int{{8, 15}}},
		{"incomplete", `{"a":{"b":1}`, [][]int{}},
		{"two lines", "{\"a\":1}\n{\"b\":2}\n", [][]int{{0, 7}, {8, 15}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := app.JsonExtractor(tc.input); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("JsonExtractor(%q) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

func recvBuffer(t *testing.T, app *App) MetricBufferMessage {
	t.Helper()
	select {
	case m := <-app.MetricBuffer:
		return m
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for MetricBuffer message")
		return MetricBufferMessage{}
	}
}

func assertNoBuffer(t *testing.T, app *App) {
	t.Helper()
	select {
	case m := <-app.MetricBuffer:
		t.Fatalf("unexpected message %q", m.Data)
	case <-time.After(60 * time.Millisecond):
	}
}

func TestRawDataParser_PerRemoteFragments(t *testing.T) {
	app, _ := newTestApp(t)
	app.spawn(app.RawDataParser)
	app.RawData <- RawDataMessage{Remote: "a", Data: `{"n":"a1",`}
	app.RawData <- RawDataMessage{Remote: "b", Data: `{"n":"b1",`}
	app.RawData <- RawDataMessage{Remote: "b", Data: `"v":2}`}
	app.RawData <- RawDataMessage{Remote: "a", Data: `"v":1}`}

	got := map[string]string{}
	for i := 0; i < 2; i++ {
		m := recvBuffer(t, app)
		got[m.Remote] = m.Data
	}
	want := map[string]string{"a": `{"n":"a1","v":1}`, "b": `{"n":"b1","v":2}`}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestRawDataParser_ClosedDiscardsTrailer(t *testing.T) {
	app, _ := newTestApp(t)
	app.spawn(app.RawDataParser)
	app.RawData <- RawDataMessage{Remote: "a", Data: `{"x":`}
	app.RawData <- RawDataMessage{Remote: "a", Closed: true}
	app.RawData <- RawDataMessage{Remote: "a", Data: `1}` + "\n" + `{"ok":1}`}
	m := recvBuffer(t, app)
	if m.Data != `{"ok":1}` {
		t.Errorf("got %q", m.Data)
	}
}

func TestRawDataParser_MultipleObjectsAndTrailer(t *testing.T) {
	app, _ := newTestApp(t)
	app.spawn(app.RawDataParser)
	app.RawData <- RawDataMessage{Remote: "a", Data: `{"a":1}{"b":2}{"c"`}
	if m := recvBuffer(t, app); m.Data != `{"a":1}` {
		t.Errorf("first %q", m.Data)
	}
	if m := recvBuffer(t, app); m.Data != `{"b":2}` {
		t.Errorf("second %q", m.Data)
	}
	assertNoBuffer(t, app)
	app.RawData <- RawDataMessage{Remote: "a", Data: `:3}` + "\n"}
	if m := recvBuffer(t, app); m.Data != `{"c":3}` {
		t.Errorf("third %q", m.Data)
	}
}

func TestRawDataParser_OversizedPayloads(t *testing.T) {
	big := strings.Repeat("x", MaxPayloadSize+10)
	tests := []struct {
		name   string
		chunks []string
		want   []string
	}{
		{
			name:   "unterminated garbage is dropped then line resumes after newline",
			chunks: []string{big, "more garbage", "tail\n" + `{"ok":1}`},
			want:   []string{`{"ok":1}`},
		},
		{
			name:   "oversized frame whose closing brace arrives in the crossing read",
			chunks: []string{`{"v":"` + strings.Repeat("y", MaxPayloadSize-100), strings.Repeat("y", 500) + `"}` + "\n" + `{"ok":2}`},
			want:   []string{`{"ok":2}`},
		},
		{
			name:   "oversized frame in one read",
			chunks: []string{`{"v":"` + big + `"}` + `{"ok":3}`},
			want:   []string{`{"ok":3}`},
		},
		{
			name:   "oversized leftover after a valid frame",
			chunks: []string{`{"ok":4}` + `{"v":"` + big, "rest\n" + `{"ok":5}`},
			want:   []string{`{"ok":4}`, `{"ok":5}`},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			app, _ := newTestApp(t)
			app.spawn(app.RawDataParser)
			go func() {
				for _, c := range tc.chunks {
					app.RawData <- RawDataMessage{Remote: "r", Data: c}
				}
			}()
			for _, w := range tc.want {
				if m := recvBuffer(t, app); m.Data != w {
					t.Fatalf("got %.60q, want %q", m.Data, w)
				}
			}
			assertNoBuffer(t, app)
		})
	}
}

func TestCapTrailer(t *testing.T) {
	small := "abc"
	if k, s := capTrailer(small); k != small || s {
		t.Error("small trailer should be kept")
	}
	big := strings.Repeat("x", MaxPayloadSize+1)
	if k, s := capTrailer(big); k != "" || !s {
		t.Error("big trailer without newline should be dropped with skip")
	}
	if k, s := capTrailer(big + "\nrest"); k != "rest" || s {
		t.Errorf("got %q %v", k, s)
	}
}

func TestMetricParser(t *testing.T) {
	tests := []struct {
		name   string
		extra  map[string]string
		data   string
		want   *metric.Metric
		wantOK bool
	}{
		{
			name: "valid", data: `{"name":"m","labels":{"a":"1"},"op":"inc","value":1}`,
			want: &metric.Metric{Name: "m", Labels: map[string]string{"a": "1"}, Operation: "inc", Value: 1},
		},
		{
			name: "null labels with extra labels", extra: map[string]string{"e": "x"},
			data: `{"name":"m","labels":null,"op":"set","value":2}`,
			want: &metric.Metric{Name: "m", Labels: map[string]string{"e": "x"}, Operation: "set", Value: 2},
		},
		{
			name: "missing labels", data: `{"name":"m","op":"set","value":2}`,
			want: &metric.Metric{Name: "m", Labels: map[string]string{}, Operation: "set", Value: 2},
		},
		{
			name: "extra labels override client labels", extra: map[string]string{"a": "server"},
			data: `{"name":"m","labels":{"a":"client","b":"2"},"op":"inc","value":1}`,
			want: &metric.Metric{Name: "m", Labels: map[string]string{"a": "server", "b": "2"}, Operation: "inc", Value: 1},
		},
		{
			name: "bucket fields", data: `{"name":"h","op":"obs","value":1,"buckets":3,"bucket_width":2,"bucket_custom":[1,2],"bucket_min":1,"bucket_max":9,"bucket_factor":2,"bucket_start":4}`,
			want: &metric.Metric{Name: "h", Labels: map[string]string{}, Operation: "obs", Value: 1, Buckets: 3, Width: 2,
				CustomBuckets: []float64{1, 2}, Min: 1, Max: 9, Factor: 2, Start: 4},
		},
		{name: "malformed json dropped", data: `{"name":`},
		{name: "not an object dropped", data: `{"name":"m","value":"str"}`},
		{name: "wrong labels type dropped", data: `{"name":"m","labels":{"a":1}}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			app, _ := newTestApp(t)
			hook := captureLogs(t)
			if tc.extra != nil {
				extraLabels = tc.extra
			}
			app.spawn(app.MetricParser)
			app.MetricBuffer <- MetricBufferMessage{Data: tc.data}
			if tc.want == nil {
				select {
				case m := <-app.LocalMetric:
					t.Fatalf("unexpected metric %+v", m)
				case <-time.After(60 * time.Millisecond):
				}
				if !hasLog(hook, log.WarnLevel, "unmarshal error") {
					t.Error("expected unmarshal warning")
				}
				return
			}
			select {
			case m := <-app.LocalMetric:
				if !reflect.DeepEqual(m, *tc.want) {
					t.Errorf("got %+v, want %+v", m, *tc.want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("timeout")
			}
		})
	}
}

func TestTruncate(t *testing.T) {
	if truncate("abc", 5) != "abc" || truncate("abcdef", 3) != "abc..." {
		t.Error("truncate")
	}
}

func TestMetricCollector_ForwardsAndCloses(t *testing.T) {
	app, _ := newTestApp(t)
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() { app.MetricCollector(server, "src"); close(done) }()

	if _, err := client.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	m := <-app.RawData
	if m.Data != "hello" || !strings.HasPrefix(m.Remote, "src#") || m.Closed {
		t.Errorf("got %+v", m)
	}
	_ = client.Close()
	end := <-app.RawData
	if !end.Closed || end.Remote != m.Remote {
		t.Errorf("expected closing message for %s, got %+v", m.Remote, end)
	}
	<-done
	if _, err := server.Write([]byte("x")); err == nil {
		t.Error("collector must close the connection")
	}
}

func TestMetricCollector_StopUnblocksFullChannel(t *testing.T) {
	app, _ := newTestApp(t)
	app.RawData = make(chan RawDataMessage) // nobody reads
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	done := make(chan struct{})
	go func() { app.MetricCollector(server, "src"); close(done) }()
	go func() { _, _ = client.Write([]byte("data")) }()
	time.Sleep(30 * time.Millisecond)
	app.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("collector did not stop")
	}
}

func TestMetricCollector_AfterStopReturnsImmediately(t *testing.T) {
	app, _ := newTestApp(t)
	app.Close()
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	app.MetricCollector(server, "x") // must not block
	if _, err := server.Write([]byte("x")); err == nil {
		t.Error("connection should be closed")
	}
}

func TestCollectorUDSServer_EndToEnd(t *testing.T) {
	app, _ := newTestApp(t)
	uds = sockPath(t, "c.sock")
	app.spawn(app.RawDataParser)
	app.spawn(app.CollectorUDSServer)

	conn := dialUDS(t, uds)
	if _, err := conn.Write([]byte(`{"a":1}` + "\n" + `{"b":2}` + "\n")); err != nil {
		t.Fatal(err)
	}
	if m := recvBuffer(t, app); m.Data != `{"a":1}` {
		t.Errorf("got %q", m.Data)
	}
	if m := recvBuffer(t, app); m.Data != `{"b":2}` {
		t.Errorf("got %q", m.Data)
	}
}

func TestCollectorUDSServer_ConcurrentClientsDoNotBlockOrMix(t *testing.T) {
	app, _ := newTestApp(t)
	uds = sockPath(t, "c.sock")
	app.spawn(app.RawDataParser)
	app.spawn(app.CollectorUDSServer)

	idle := dialUDS(t, uds) // connected but silent: must not block others
	_ = idle
	c1 := dialUDS(t, uds)
	c2 := dialUDS(t, uds)
	_, _ = c1.Write([]byte(`{"who":"c1",`))
	_, _ = c2.Write([]byte(`{"who":"c2",`))
	time.Sleep(50 * time.Millisecond)
	_, _ = c2.Write([]byte(`"n":2}`))
	_, _ = c1.Write([]byte(`"n":1}`))
	got := map[string]bool{}
	for i := 0; i < 2; i++ {
		got[recvBuffer(t, app).Data] = true
	}
	if !got[`{"who":"c1","n":1}`] || !got[`{"who":"c2","n":2}`] {
		t.Errorf("got %v", got)
	}
}

func TestCollectorUDSServer_SocketMode(t *testing.T) {
	tests := []struct {
		name   string
		parsed bool
		mode   os.FileMode
		want   os.FileMode
	}{
		{"unparsed flags keep historical 0777", false, 0, 0o777},
		{"explicit 0660", true, 0o660, 0o660},
		{"explicit 0600", true, 0o600, 0o600},
		{"explicit 0000 is not widened", true, 0, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			app, _ := newTestApp(t)
			uds = sockPath(t, "m.sock")
			udsModeParsed, udsMode = tc.parsed, tc.mode
			app.spawn(app.CollectorUDSServer)
			waitFor(t, "socket", func() bool { _, err := os.Lstat(uds); return err == nil })
			var fi os.FileInfo
			waitFor(t, "mode", func() bool {
				var err error
				fi, err = os.Lstat(uds)
				return err == nil && fi.Mode().Perm() == tc.want
			})
		})
	}
}

func TestCollectorUDSServer_ReplacesStaleSocket(t *testing.T) {
	app, _ := newTestApp(t)
	uds = sockPath(t, "s.sock")
	stale, err := net.Listen("unix", uds)
	if err != nil {
		t.Fatal(err)
	}
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = stale.Close()

	app.spawn(app.RawDataParser)
	app.spawn(app.CollectorUDSServer)
	conn := dialUDS(t, uds)
	_, _ = conn.Write([]byte(`{"a":1}`))
	if m := recvBuffer(t, app); m.Data != `{"a":1}` {
		t.Errorf("got %q", m.Data)
	}
}

func TestCollectorUDSServer_RefusesToRemoveRegularFile(t *testing.T) {
	app, _ := newTestApp(t)
	hook := captureLogs(t)
	uds = sockPath(t, "important.txt")
	if err := os.WriteFile(uds, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	app.CollectorUDSServer() // returns by itself
	b, err := os.ReadFile(uds)
	if err != nil || string(b) != "keep me" {
		t.Errorf("regular file was clobbered: %q %v", b, err)
	}
	if !hasLog(hook, log.ErrorLevel, "Listen uds error") {
		t.Error("expected listen error log")
	}
}

func TestCollectorUDSServer_ListenError(t *testing.T) {
	app, _ := newTestApp(t)
	uds = "/nonexistent-dir-xyz/s.sock"
	app.CollectorUDSServer() // must return, not panic
}

func TestCollectorUDSServer_NoSocketLeftBehindOnClose(t *testing.T) {
	app, _ := newTestApp(t)
	uds = sockPath(t, "g.sock")
	app.spawn(app.CollectorUDSServer)
	dialUDS(t, uds)
	app.Close()
	if _, err := os.Lstat(uds); !os.IsNotExist(err) {
		t.Errorf("socket should be unlinked by its own listener, err=%v", err)
	}
}

func TestCollectorUDSServerPool(t *testing.T) {
	app, _ := newTestApp(t)
	dir := shortDir(t)
	p1, p2 := dir+"/p1.sock", dir+"/p2.sock"
	udsPool = p1 + "," + p2
	app.spawn(app.RawDataParser)
	app.spawn(app.CollectorUDSServerPool)
	for _, p := range []string{p1, p2} {
		c := dialUDS(t, p)
		_, _ = c.Write([]byte(`{"p":"` + p[len(p)-7:] + `"}`))
		m := recvBuffer(t, app)
		if !strings.HasPrefix(m.Remote, p+"#") {
			t.Errorf("remote %q for pool socket %q", m.Remote, p)
		}
	}
}

func TestCollectorUDSServerPool_Empty(t *testing.T) {
	app, _ := newTestApp(t)
	udsPool = ""
	app.CollectorUDSServerPool()
}

func TestClose_ClosesClientConnections(t *testing.T) {
	app, _ := newTestApp(t)
	uds = sockPath(t, "k.sock")
	app.spawn(app.CollectorUDSServer)
	conn := dialUDS(t, uds)
	time.Sleep(50 * time.Millisecond) // let the server accept
	app.Close()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err == nil {
		t.Error("expected EOF after Close")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Error("connection was not closed by Close")
	}
}
