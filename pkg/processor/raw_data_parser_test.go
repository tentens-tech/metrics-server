package processor

import (
	"strings"
	"testing"
	"time"
)

func setupApp() *App {
	return &App{
		RawData:      make(chan RawDataMessage, 2),
		MetricBuffer: make(chan MetricBufferMessage, 2),
	}
}

func TestRawDataParser_Fragments(t *testing.T) {
	app := setupApp()
	go app.RawDataParser()

	frag1 := `{"name":"test",`
	frag2 := `"value":123}`
	app.RawData <- RawDataMessage{Data: frag1, Remote: "udp"}
	app.RawData <- RawDataMessage{Data: frag2, Remote: "udp"}

	select {
	case msg := <-app.MetricBuffer:
		want := `{"name":"test","value":123}`
		if strings.TrimSpace(msg.Data) != want {
			t.Errorf("MetricBuffer = %q, want %q", msg.Data, want)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Timeout: не отримали complete JSON")
	}

	select {
	case extra := <-app.MetricBuffer:
		t.Fatalf("Unexpected extra message: %v", extra)
	default:
	}
}

func TestRawDataParser_CompleteAndFragment(t *testing.T) {
	app := setupApp()
	go app.RawDataParser()

	full := `{"id":1}`
	frag := `{"id":2`
	app.RawData <- RawDataMessage{Data: full, Remote: "udp"}
	app.RawData <- RawDataMessage{Data: frag, Remote: "udp"}

	select {
	case msg := <-app.MetricBuffer:
		if strings.TrimSpace(msg.Data) != full {
			t.Errorf("First = %q, want %q", msg.Data, full)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Timeout for first full JSON")
	}

	time.Sleep(50 * time.Millisecond)
	select {
	case extra := <-app.MetricBuffer:
		t.Fatalf("Unexpected message for incomplete fragment: %v", extra)
	default:
	}
}
