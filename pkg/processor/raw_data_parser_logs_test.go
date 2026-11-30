package processor

import (
	"bytes"
	"log"
	"os"
	"strings"
	"testing"
	"time"
)

func TestRawDataParser_NoJsonErrors(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)

	app := &App{
		RawData:      make(chan RawDataMessage, 1),
		MetricBuffer: make(chan MetricBufferMessage, 1),
	}
	go app.RawDataParser()

	app.RawData <- RawDataMessage{Data: `{"ok":true}`, Remote: "udp"}

	time.Sleep(50 * time.Millisecond)

	if strings.Contains(buf.String(), "unexpected end of JSON input") {
		t.Error("Знайшли помилку unexpected end of JSON input у логах")
	}
}
