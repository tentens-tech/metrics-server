package processor

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
)

// JsonExtractor returns the [start, end) offsets of every complete top-level
// JSON object found in data. Braces inside JSON strings are ignored and a
// newline discards any unfinished object.
func (app *App) JsonExtractor(data string) [][]int { //nolint:revive // exported name kept for API compatibility
	var depth, startPosition int
	var inString, escaped bool
	positions := make([][]int, 0)
	for i := 0; i < len(data); i++ {
		c := data[i]
		if c == '\n' {
			depth = 0
			startPosition = 0
			inString = false
			escaped = false
			continue
		}
		if depth > 0 && inString {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = depth > 0
		case '{':
			if depth == 0 {
				startPosition = i
			}
			depth++
		case '}':
			if depth == 0 {
				continue
			}
			depth--
			if depth == 0 {
				positions = append(positions, []int{startPosition, i + 1})
			}
		}
	}
	return positions
}

// effectiveUDSMode returns the configured socket mode exactly (including 0).
// Only when flags were never parsed (embedding/tests) does it fall back to the
// historical default.
func effectiveUDSMode() os.FileMode {
	if !udsModeParsed {
		return 0o777
	}
	return udsMode
}

// CollectorUDSServer serves the primary -uds socket until Close.
func (app *App) CollectorUDSServer() {
	app.serveUDS(uds)
}

// CollectorUDSServerPool serves every socket of -uds-pool in its own
// goroutine and returns immediately.
func (app *App) CollectorUDSServerPool() {
	if udsPool == "" {
		log.Debugf("UDS pool is empty")
		return
	}
	for _, udsPath := range strings.Split(udsPool, ",") {
		app.spawn(func() { app.serveUDS(udsPath) })
	}
}

// serveUDS listens on path and serves clients until the listener is closed.
func (app *App) serveUDS(path string) {
	if err := removeStaleSocket(path); err != nil {
		log.Printf("Listen uds error. %v", err)
		return
	}
	log.Printf("Listen uds %v for metric collection", path)
	l, err := net.Listen("unix", path)
	if err != nil {
		log.Printf("Listen uds error. %v", err)
		return
	}
	if err = os.Chmod(path, effectiveUDSMode()); err != nil { // #nosec G302 -- mode is operator configurable, default keeps clients of any uid working
		log.Errorf("Set uds file attributes error. %v", err)
		_ = l.Close()
		return
	}
	if !app.trackCloser(l, func() { _ = l.Close() }) {
		return
	}
	defer app.untrackCloser(l)

	sem := make(chan struct{}, MaxConnections)
	for {
		fd, err := l.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			log.Printf("Accept uds message error. %v", err)
			select {
			case <-app.stop:
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-app.stop:
			_ = fd.Close()
			return
		}
		app.spawn(func() {
			defer func() { <-sem }()
			app.MetricCollector(fd, path)
		})
	}
}

// sendRaw delivers msg to the raw data parser unless the app is stopping.
func (app *App) sendRaw(msg RawDataMessage) bool {
	select {
	case app.RawData <- msg:
		return true
	case <-app.stop:
		return false
	}
}

// MetricCollector reads raw bytes from c until it is closed and forwards them
// to the RawDataParser. It always closes c.
func (app *App) MetricCollector(c net.Conn, source string) {
	key := &c
	if !app.trackCloser(key, func() { _ = c.Close() }) {
		return
	}
	defer app.untrackCloser(key)
	defer func() { _ = c.Close() }()

	remote := fmt.Sprintf("%s#%d", source, app.connSeq.Add(1))
	defer app.sendRaw(RawDataMessage{Remote: remote, Closed: true})

	buf := make([]byte, ListenerBuffer)
	for {
		nr, err := c.Read(buf)
		if nr > 0 {
			if !app.sendRaw(RawDataMessage{Data: string(buf[:nr]), Remote: remote}) {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				log.Warnf("Unable to read new message. %v", err)
			}
			return
		}
	}
}

// capTrailer bounds the unterminated data kept for a connection. When s is too
// large it keeps only the (small enough) partial line after the last newline;
// skip reports that the rest of the current line must be discarded.
func capTrailer(s string) (kept string, skip bool) {
	if len(s) <= MaxPayloadSize {
		return s, false
	}
	if i := strings.LastIndexByte(s, '\n'); i >= 0 && len(s)-i-1 <= MaxPayloadSize {
		return s[i+1:], false
	}
	return "", true
}

// RawDataParser reassembles the byte stream of every connection into complete
// JSON objects. Frames larger than MaxPayloadSize are dropped together with
// the remainder of their line.
func (app *App) RawDataParser() {
	trailers := make(map[string]string)
	skipping := make(map[string]bool)

	for {
		var dataMessage RawDataMessage
		select {
		case <-app.stop:
			return
		case dataMessage = <-app.RawData:
		}
		remote := dataMessage.Remote
		if dataMessage.Closed {
			delete(trailers, remote)
			delete(skipping, remote)
			continue
		}
		incoming := dataMessage.Data
		if skipping[remote] {
			i := strings.IndexByte(incoming, '\n')
			if i < 0 {
				continue
			}
			incoming = incoming[i+1:]
			delete(skipping, remote)
		}
		// Prepend any leftover trailer to the newly received data
		data := trailers[remote] + incoming
		// Clear the trailer now that it's been merged
		delete(trailers, remote)

		// Identify the start/end indices of all complete JSON objects in the buffer
		positions := app.JsonExtractor(data)

		// If none were found, save the entire buffer as the next trailer
		if len(positions) == 0 {
			kept, skip := capTrailer(data)
			if kept != data {
				log.Warnf("Dropping oversized data without a complete JSON object from %v", remote)
			}
			trailers[remote] = kept
			if skip {
				skipping[remote] = true
			}
			continue
		}

		// Otherwise, send each complete JSON fragment into the MetricBuffer
		for i, pos := range positions {
			start, end := pos[0], pos[1]
			if end-start > MaxPayloadSize {
				log.Warnf("Dropping oversized JSON object (%d bytes) from %v", end-start, remote)
			} else {
				select {
				case app.MetricBuffer <- MetricBufferMessage{Data: data[start:end], Remote: remote}:
				case <-app.stop:
					return
				}
			}
			// After the last object, if there's any leftover, store it as the new trailer
			if i == len(positions)-1 && end < len(data) && data[end:] != "\n" {
				kept, skip := capTrailer(data[end:])
				if kept != data[end:] {
					log.Warnf("Dropping oversized trailing data from %v", remote)
				}
				trailers[remote] = kept
				if skip {
					skipping[remote] = true
				}
			}
		}
	}
}

// parseMetric decodes one JSON object and applies the configured extra labels.
func parseMetric(data string) (metric.Metric, error) {
	m := metric.Metric{Labels: make(map[string]string, 20)}
	if err := json.Unmarshal([]byte(data), &m); err != nil {
		return metric.Metric{}, err
	}
	if m.Labels == nil {
		m.Labels = make(map[string]string, len(extraLabels))
	}
	for k, v := range extraLabels {
		m.Labels[k] = v
	}
	return m, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// MetricParser decodes JSON objects into metrics. Malformed objects are
// logged and dropped.
func (app *App) MetricParser() {
	for {
		var dataMessage MetricBufferMessage
		select {
		case <-app.stop:
			return
		case dataMessage = <-app.MetricBuffer:
		}
		log.Debugf("[RAW PARSED METRIC]: %v\n", dataMessage.Data)
		m, err := parseMetric(dataMessage.Data)
		if err != nil {
			log.Warnf("Metric %v unmarshal error, %v", truncate(dataMessage.Data, 256), err)
			continue
		}
		log.Debugf("[RECEIVED]: %+v\n", m)

		select {
		case app.LocalMetric <- m:
		case <-app.stop:
			return
		}
	}
}
