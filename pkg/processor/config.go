package processor

import (
	"bufio"
	"flag"
	"io"
	"os"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

var (
	debug               bool
	ready               bool
	metricCleanUp       bool
	socket              string
	uds                 string
	udsPool             string
	remote              string
	vmagentURL          string
	vmagentPushInterval time.Duration
	vmagentPushTimeout  time.Duration
	pushMode            bool
	labelsFilePath      string
	pyroscopeUrl        string
	extraLabels         map[string]string
	shutdownDelay       time.Duration
	metricTTL           time.Duration
)

func InitFlags() {
	var extraLabelsflag string
	extraLabels = make(map[string]string, 10)
	flag.BoolVar(&debug, "debug", false, "enable debug log level")
	flag.BoolVar(&metricCleanUp, "metric-clean-up", false, "enable clean up metric via metric-ttl time after creation")
	flag.StringVar(&socket, "socket", MetricPort, "prometheus exporter tcp socket")
	flag.StringVar(&uds, "uds", UDS, "path to collector unix domain socket file")
	flag.StringVar(&udsPool, "uds-pool", "", "comma separated list of unix domain sockets")
	flag.StringVar(&remote, "remote", "", "DEPRECATED: when set, enables push-mode. Value is ignored — push URL is taken from -vmagent-url")
	flag.StringVar(&vmagentURL, "vmagent-url", "http://vmagent-vmagent.monitoring.svc.cluster.local:8429/api/v1/import/prometheus", "vmagent ingestion endpoint (push-mode only)")
	flag.DurationVar(&vmagentPushInterval, "vmagent-push-interval", 15*time.Second, "interval between push-mode exports to vmagent")
	flag.DurationVar(&vmagentPushTimeout, "vmagent-push-timeout", 5*time.Second, "HTTP timeout for push-mode exports to vmagent")
	flag.StringVar(&extraLabelsflag, "extra-labels", "", "coma separated metrics extra labels (extra-labels=label1:value2,label2:value2)")
	flag.StringVar(&labelsFilePath, "extra-labels-file-path", "", "read file with key=value labels (same as the java properties format)")
	flag.StringVar(&pyroscopeUrl, "pyroscope-url", "", "pyroscope profiler address, e.g http://localhost:4040")
	flag.DurationVar(&shutdownDelay, "shutdown-delay", time.Second*0, "delay for graceful shutdown in case of kill signal or shutdown metric was received")
	flag.DurationVar(&metricTTL, "metric-ttl", time.Hour*24, "enable metric clean up via specified amount of time from http endpoint")
	flag.Parse()

	pushMode = remote != ""
	if pushMode {
		log.Debugf("-remote value '%s' enables push-mode; URL is taken from -vmagent-url", remote)
	}

	if labelsFilePath != "" {
		labelsFile, err := os.Open(labelsFilePath)
		if err != nil {
			log.Errorf("Cannot read the labels file %v", labelsFilePath)
		}
		defer labelsFile.Close()
		reader := bufio.NewReader(labelsFile)
		for {
			var line string
			line, err = reader.ReadString('\n')
			if equal := strings.Index(line, "="); equal >= 0 {
				if key := strings.TrimSpace(line[:equal]); len(key) > 0 {
					value := ""
					if len(line) > equal {
						value = strings.TrimSpace(line[equal+1:])
					}
					extraLabels[key] = strings.Replace(value, "\"", "", -1)
				}
			}
			if err == io.EOF {
				break
			}
		}
	}

	if len(extraLabelsflag) > 0 {
		extraLabelsKV := strings.Split(extraLabelsflag, ",")
		for _, kv := range extraLabelsKV {
			v := strings.Split(kv, ":")
			extraLabels[v[0]] = v[1]
		}
		log.Debugf("[LABELS] %v\n", extraLabels)
	}

	if debug {
		log.SetLevel(log.DebugLevel)
	} else {
		log.SetLevel(log.InfoLevel)
	}
}
