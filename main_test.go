package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestMain doubles as the entry point of the helper process: when
// METRICS_SERVER_HELPER is set the test binary behaves like the real binary.
func TestMain(m *testing.M) {
	if os.Getenv("METRICS_SERVER_HELPER") == "1" {
		os.Args = append(os.Args[:1], strings.Fields(os.Getenv("METRICS_SERVER_ARGS"))...)
		main()
		return
	}
	os.Exit(m.Run())
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

func TestBinary_PullModeAndGracefulShutdown(t *testing.T) {
	dir, err := os.MkdirTemp("", "ms")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	sock := filepath.Join(dir, "m.sock")
	port := freePort(t)

	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), "METRICS_SERVER_HELPER=1",
		fmt.Sprintf("METRICS_SERVER_ARGS=-uds=%s -socket=127.0.0.1:%d -extra-labels=env:ci", sock, port))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	var conn net.Conn
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if conn, err = net.Dial("unix", sock); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if conn == nil {
		t.Fatalf("socket never came up: %v", err)
	}
	_, _ = conn.Write([]byte(`{"name":"binary_smoke_total","labels":{"a":"1"},"op":"inc","value":1}` + "\n"))
	_ = conn.Close()

	url := fmt.Sprintf("http://127.0.0.1:%d/metrics", port)
	ok := false
	for time.Now().Before(deadline) && !ok {
		if resp, err := http.Get(url); err == nil {
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			ok = strings.Contains(string(b), `binary_smoke_total{a="1",env="ci"} 1`)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !ok {
		t.Fatal("metric never appeared on /metrics")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Errorf("exit status: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("process did not exit after SIGTERM")
	}
	if _, err := os.Lstat(sock); !os.IsNotExist(err) {
		t.Errorf("socket file should be removed on shutdown, err=%v", err)
	}
}
