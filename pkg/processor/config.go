package processor

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/pusher"
)

// maxLabelsFileSize bounds how much of -extra-labels-file-path is read.
const maxLabelsFileSize = 1 << 20

// defaultUDSMode keeps the historical world-writable permission of the
// collector sockets so that clients running under any uid can connect.
const defaultUDSMode = "0777"

var (
	debug               bool
	ready               atomic.Bool
	metricCleanUp       bool
	socket              string
	uds                 string
	udsPool             string
	udsModeFlag         string
	udsMode             os.FileMode
	udsModeParsed       bool
	remote              string
	vmagentURL          string
	vmagentPushInterval time.Duration
	vmagentPushTimeout  time.Duration
	pushFormat          pusher.Format
	pushMode            bool
	labelsFilePath      string
	pyroscopeURL        string
	extraLabels         map[string]string
	shutdownDelay       time.Duration
	metricTTL           time.Duration
)

// InitFlags parses the process command line (flag.CommandLine, os.Args) and
// fills the package configuration. The flag package exits the process on
// errors, as before.
func InitFlags() {
	if err := ParseFlags(flag.CommandLine, os.Args[1:]); err != nil {
		log.Fatalf("invalid flags: %v", err)
	}
}

// ParseFlags defines every command line flag on fs, parses args and applies
// the resulting configuration. It can be called repeatedly with fresh
// FlagSets.
func ParseFlags(fs *flag.FlagSet, args []string) error {
	var extraLabelsFlag, pushFormatFlag string
	extraLabels = make(map[string]string, 10)
	fs.BoolVar(&debug, "debug", false, "enable debug log level")
	fs.BoolVar(&metricCleanUp, "metric-clean-up", false, "enable clean up metric via metric-ttl time after creation")
	fs.StringVar(&socket, "socket", MetricPort, "prometheus exporter tcp socket")
	fs.StringVar(&uds, "uds", UDS, "path to collector unix domain socket file")
	fs.StringVar(&udsPool, "uds-pool", "", "comma separated list of unix domain sockets")
	fs.StringVar(&udsModeFlag, "uds-mode", defaultUDSMode, "octal permission bits of the unix domain socket files")
	fs.StringVar(&remote, "remote", "", "DEPRECATED: when set, enables push-mode. Value is ignored — push URL is taken from -vmagent-url")
	fs.StringVar(&vmagentURL, "vmagent-url", "http://vmagent-vmagent.monitoring.svc.cluster.local:8429/api/v1/import/prometheus", "vmagent ingestion endpoint (push-mode only)")
	fs.DurationVar(&vmagentPushInterval, "vmagent-push-interval", 15*time.Second, "interval between push-mode exports to vmagent")
	fs.DurationVar(&vmagentPushTimeout, "vmagent-push-timeout", 5*time.Second, "HTTP timeout for push-mode exports to vmagent")
	fs.StringVar(&pushFormatFlag, "push-format", string(pusher.FormatAuto),
		"push-mode payload format: auto (text for Pushgateway URLs with /metrics/job/ in the path, remote-write when the -vmagent-url path ends with /api/v1/write, /api/v1/push, /api/v1/receive or /api/prom/push, text otherwise), text (Prometheus text format, vmagent import, Pushgateway) or remote-write (Prometheus remote write 1.0)")
	fs.StringVar(&extraLabelsFlag, "extra-labels", "", "coma separated metrics extra labels (extra-labels=label1:value2,label2:value2)")
	fs.StringVar(&labelsFilePath, "extra-labels-file-path", "", "read file with key=value labels (same as the java properties format)")
	fs.StringVar(&pyroscopeURL, "pyroscope-url", "", "pyroscope profiler address, e.g http://localhost:4040")
	fs.DurationVar(&shutdownDelay, "shutdown-delay", time.Second*0, "delay for graceful shutdown in case of kill signal or shutdown metric was received")
	fs.DurationVar(&metricTTL, "metric-ttl", time.Hour*24, "enable metric clean up via specified amount of time from http endpoint")
	if err := fs.Parse(args); err != nil {
		return err
	}

	mode, err := strconv.ParseUint(udsModeFlag, 8, 32)
	if err != nil || mode > 0o777 {
		return fmt.Errorf("invalid -uds-mode %q: want octal permission bits such as 0660", udsModeFlag)
	}
	udsMode = os.FileMode(mode)
	udsModeParsed = true

	if pushFormat, err = pusher.ParseFormat(pushFormatFlag); err != nil {
		return fmt.Errorf("invalid -push-format: %w", err)
	}

	pushMode = remote != ""
	if pushMode {
		log.Debugf("-remote value '%s' enables push-mode; URL is taken from -vmagent-url", remote)
	}

	if labelsFilePath != "" {
		if err := loadLabelsFile(labelsFilePath, extraLabels); err != nil {
			log.Errorf("Cannot read the labels file %v: %v", labelsFilePath, err)
		}
	}

	if len(extraLabelsFlag) > 0 {
		parseExtraLabels(extraLabelsFlag, extraLabels)
		log.Debugf("[LABELS] %v\n", extraLabels)
	}

	if debug {
		log.SetLevel(log.DebugLevel)
	} else {
		log.SetLevel(log.InfoLevel)
	}
	return nil
}

// parseExtraLabels parses "k1:v1,k2:v2" into dst. Malformed entries are
// skipped with a warning instead of aborting the process.
//
// BEHAVIOUR CHANGE: only the first ':' separates key from value, so
// "endpoint:host:8429" yields endpoint="host:8429". Previously the value was
// truncated at the second colon (endpoint="host"), and an entry without a
// colon crashed the process.
func parseExtraLabels(s string, dst map[string]string) {
	for _, kv := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(kv, ":")
		// Trim like loadLabelsFile does, so "a:1, b:2" gives the key "b".
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !ok || k == "" {
			log.Warnf("Ignoring malformed extra label %q, want key:value", kv)
			continue
		}
		dst[k] = v
	}
}

// loadLabelsFile reads a Java-properties-like file (key=value per line) into
// dst. Quotes are stripped from values.
func loadLabelsFile(path string, dst map[string]string) error {
	f, err := os.Open(path) // #nosec G304 -- path is an operator supplied flag
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	reader := bufio.NewReader(io.LimitReader(f, maxLabelsFileSize))
	for {
		line, err := reader.ReadString('\n')
		if equal := strings.Index(line, "="); equal >= 0 {
			if key := strings.TrimSpace(line[:equal]); len(key) > 0 {
				value := strings.TrimSpace(line[equal+1:])
				dst[key] = strings.ReplaceAll(value, "\"", "")
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}
