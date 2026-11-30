package pusher

import (
	"fmt"
	"net/url"
	"strings"
)

// Format is the wire format of the pushed payload.
type Format string

const (
	// FormatAuto picks FormatRemoteWrite or FormatText from the push URL,
	// see ResolveFormat.
	FormatAuto Format = "auto"
	// FormatText is the Prometheus text exposition format, as accepted by
	// vmagent /api/v1/import/prometheus and the Pushgateway.
	FormatText Format = "text"
	// FormatRemoteWrite is Prometheus remote write 1.0: a snappy compressed
	// protobuf WriteRequest.
	FormatRemoteWrite Format = "remote-write"
)

// Formats lists the accepted values of ParseFormat.
var Formats = []Format{FormatAuto, FormatText, FormatRemoteWrite}

// remoteWritePaths are URL path suffixes of well-known remote write receivers.
var remoteWritePaths = []string{
	"/api/v1/write",   // Prometheus --web.enable-remote-write-receiver, VictoriaMetrics, vmagent
	"/api/v1/push",    // Grafana Mimir, Cortex
	"/api/v1/receive", // Thanos Receive
	"/api/prom/push",  // Cortex, Grafana Cloud (legacy path)
}

// ParseFormat validates s as a Format.
func ParseFormat(s string) (Format, error) {
	for _, f := range Formats {
		if string(f) == s {
			return f, nil
		}
	}
	names := make([]string, len(Formats))
	for i, f := range Formats {
		names[i] = string(f)
	}
	return "", fmt.Errorf("unknown push format %q, want one of %s", s, strings.Join(names, ", "))
}

// ResolveFormat turns FormatAuto into a concrete format for pushURL:
// FormatRemoteWrite when the URL path ends with a well-known remote write
// path such as /api/v1/write, FormatText otherwise. Other formats are
// returned unchanged.
func ResolveFormat(f Format, pushURL string) Format {
	if f != FormatAuto {
		return f
	}
	u, err := url.Parse(pushURL)
	if err != nil {
		return FormatText
	}
	p := strings.TrimRight(u.Path, "/")
	for _, suffix := range remoteWritePaths {
		if strings.HasSuffix(p, suffix) {
			return FormatRemoteWrite
		}
	}
	return FormatText
}
