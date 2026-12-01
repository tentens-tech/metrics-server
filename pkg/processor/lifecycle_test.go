package processor

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// shortDrain shortens the shutdown drain bounds for the test.
func shortDrain(t *testing.T, grace, timeout time.Duration) {
	t.Helper()
	g, d := connDrainGrace, shutdownDrainTimeout
	connDrainGrace, shutdownDrainTimeout = grace, timeout
	t.Cleanup(func() { connDrainGrace, shutdownDrainTimeout = g, d })
}

// pushReceiver is an httptest vmagent that keeps the bodies it received.
type pushReceiver struct {
	*httptest.Server
	mu     sync.Mutex
	bodies []string
}

func newPushReceiver(t *testing.T) *pushReceiver {
	t.Helper()
	r := &pushReceiver{}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.bodies = append(r.bodies, string(b))
		r.mu.Unlock()
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *pushReceiver) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.bodies...)
}

// sigterm runs the signal handler for SIGTERM synchronously, as the process
// does, with the exit stubbed out.
func sigterm(t *testing.T) {
	t.Helper()
	codes := make(chan int, 1)
	exitFunc = func(c int) { codes <- c }
	sig := make(chan os.Signal, 1)
	sig <- syscall.SIGTERM
	handleSignals(sig)
	if c := <-codes; c != 0 {
		t.Errorf("exit code %d", c)
	}
}

func TestShutdown_EventsWrittenRightBeforeSIGTERMReachTheFinalPush(t *testing.T) {
	for _, keepOpen := range []bool{false, true} {
		t.Run(fmt.Sprintf("client keeps the connection open=%v", keepOpen), func(t *testing.T) {
			recv := newPushReceiver(t)
			dir := shortDir(t)
			sock, pool := dir+"/main.sock", dir+"/pool.sock"
			// -shutdown-delay is 0 and the interval never fires: only the
			// final flush can deliver the events.
			_, err := startArgs(t, "-uds="+sock, "-uds-pool="+pool, "-remote=1", "-vmagent-url="+recv.URL,
				"-vmagent-push-interval=1h", "-vmagent-push-timeout=2s")
			if err != nil {
				t.Fatal(err)
			}
			shortDrain(t, 200*time.Millisecond, 5*time.Second)

			const n = 300
			var wg sync.WaitGroup
			for _, p := range []string{sock, pool} {
				conn, err := net.Dial("unix", p)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.Close() })
				wg.Add(1)
				go func() {
					defer wg.Done()
					var b strings.Builder
					for i := 0; i < n; i++ {
						fmt.Fprintf(&b, `{"name":"drain_total","labels":{"via":%q},"op":"inc","value":1}`+"\n", filepath.Base(p))
					}
					fmt.Fprintf(&b, `{"name":"drain_last","labels":{"via":%q},"op":"set","value":42}`, filepath.Base(p))
					if _, err := conn.Write([]byte(b.String())); err != nil {
						t.Error(err)
					}
					if !keepOpen {
						_ = conn.Close()
					}
				}()
			}
			wg.Wait()
			sigterm(t)

			bodies := recv.all()
			if len(bodies) != 1 {
				t.Fatalf("pushes = %d, want exactly the final flush", len(bodies))
			}
			for _, via := range []string{"main.sock", "pool.sock"} {
				for _, want := range []string{
					fmt.Sprintf(`drain_total{via=%q} %d`, via, n),
					fmt.Sprintf(`drain_last{via=%q} 42`, via),
				} {
					if !strings.Contains(bodies[0], want) {
						t.Errorf("final push misses %s", want)
					}
				}
			}
			for _, p := range []string{sock, pool} {
				if _, err := os.Lstat(p); !os.IsNotExist(err) {
					t.Errorf("%s should be removed (err=%v)", p, err)
				}
			}
		})
	}
}

func TestDrain_StopsAcceptingBeforeTheFlush(t *testing.T) {
	sock := sockPath(t, "d.sock")
	app, err := startArgs(t, "-uds="+sock, "-socket="+freeAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	shortDrain(t, 100*time.Millisecond, 2*time.Second)
	conn := dialUDS(t, sock)
	if !app.Drain(shutdownDrainTimeout) {
		t.Fatal("drain did not complete")
	}
	if _, err := net.Dial("unix", sock); err == nil {
		t.Error("new connections must be refused after Drain")
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Error("open connection should be closed after the grace period")
	}
	if !app.Drain(time.Millisecond) {
		t.Error("a second Drain returns the result of the first")
	}
}

func TestDrain_IsBoundedWhenThePipelineIsStuck(t *testing.T) {
	app, _ := newTestApp(t)
	shortDrain(t, 50*time.Millisecond, 300*time.Millisecond)
	// a pipeline that never finishes
	app.pipelineDone = make(chan struct{})
	start := time.Now()
	if app.Drain(shutdownDrainTimeout) {
		t.Error("drain must report the timeout")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("drain took %s", took)
	}
}

func TestDrain_IsBoundedWhenAHandlerIsStuck(t *testing.T) {
	app, _ := newTestApp(t)
	shortDrain(t, 50*time.Millisecond, 300*time.Millisecond)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	app.spawnIngest(func() { <-release })
	if app.Drain(shutdownDrainTimeout) {
		t.Error("drain must report the timeout")
	}
}

func TestDrain_AfterCloseIsANoop(t *testing.T) {
	app, _ := newTestApp(t)
	app.Close()
	if app.Drain(time.Second) {
		t.Error("drain after Close must report false")
	}
}

func TestStart_SocketErrorsFailTheStart(t *testing.T) {
	dir := shortDir(t)
	regular := filepath.Join(dir, "regular.txt")
	if err := os.WriteFile(regular, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	good := filepath.Join(dir, "good.sock")
	tests := []struct {
		name, uds, pool, want string
	}{
		{"missing directory", "/nonexistent-dir-xyz/s.sock", "", "/nonexistent-dir-xyz/s.sock"},
		{"regular file at the socket path", regular, "", "exists and is not a socket"},
		{"bad pool socket after a good one", good, "/nonexistent-dir-xyz/p.sock", "/nonexistent-dir-xyz/p.sock"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			addr := freeAddr(t)
			args := []string{"-uds=" + tc.uds, "-socket=" + addr}
			if tc.pool != "" {
				args = append(args, "-uds-pool="+tc.pool)
			}
			ready.Store(false)
			app, err := startArgs(t, args...)
			if err == nil {
				t.Fatalf("expected an error, got app %v", app)
			}
			if !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "unix socket") {
				t.Errorf("error %q should name the socket (%s)", err, tc.want)
			}
			if ready.Load() {
				t.Error("must not be ready after a failed start")
			}
			if runningApp.Load() != nil {
				t.Error("a failed start must not leave a running app")
			}
			if _, err := http.Get("http://" + addr + "/health"); err == nil {
				t.Error("no HTTP server may run after a failed start")
			}
			if _, err := os.Lstat(good); !os.IsNotExist(err) {
				t.Errorf("sockets created before the error must be removed (err=%v)", err)
			}
		})
	}
	if b, err := os.ReadFile(regular); err != nil || string(b) != "keep me" {
		t.Errorf("regular file was clobbered: %q %v", b, err)
	}
}

func TestStart_SocketsExistWhenReady(t *testing.T) {
	dir := shortDir(t)
	sock, pool := dir+"/a.sock", dir+"/b.sock"
	if _, err := startArgs(t, "-uds="+sock, "-uds-pool="+pool+",,"+sock, "-socket="+freeAddr(t)); err != nil {
		t.Fatal(err)
	}
	if !ready.Load() {
		t.Fatal("not ready")
	}
	// no waiting: the sockets must be there as soon as Start returns
	for _, p := range []string{sock, pool} {
		c, err := net.Dial("unix", p)
		if err != nil {
			t.Errorf("dial %s: %v", p, err)
			continue
		}
		_ = c.Close()
	}
}

func TestUDSPaths(t *testing.T) {
	resetGlobals(t)
	uds, udsPool = "/a", " /b ,, /a,/c,/b"
	if got, want := udsPaths(), []string{"/a", "/b", "/c"}; !reflect.DeepEqual(got, want) {
		t.Errorf("udsPaths = %v, want %v", got, want)
	}
}

func TestStart_TTLCleanUpRunsWithoutNewEvents(t *testing.T) {
	sock := sockPath(t, "ttl.sock")
	app, err := startArgs(t, "-uds="+sock, "-socket="+freeAddr(t), "-metric-clean-up", "-metric-ttl=200ms")
	if err != nil {
		t.Fatal(err)
	}
	conn := dialUDS(t, sock)
	_, _ = conn.Write([]byte(`{"name":"idle_ttl_gauge","labels":{"a":"1"},"op":"set","value":1}` + "\n"))
	waitFor(t, "series", func() bool { return find(t, app.gatherer(), "idle_ttl_gauge", map[string]string{"a": "1"}) != nil })
	// nothing else is sent: the clean-up ticker alone removes the series
	waitFor(t, "clean up", func() bool { return find(t, app.gatherer(), "idle_ttl_gauge", map[string]string{"a": "1"}) == nil })
}
