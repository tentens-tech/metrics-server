package pusher

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
)

type VmagentPusher struct {
	url      string
	client   *http.Client
	gatherer prometheus.Gatherer
	interval time.Duration
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	started  atomic.Bool
	ctx      context.Context
	cancel   context.CancelFunc

	pushes   *prometheus.CounterVec
	duration prometheus.Histogram
	bytes    prometheus.Histogram
}

func NewVmagentPusher(url string, interval, timeout time.Duration, gatherer prometheus.Gatherer) *VmagentPusher {
	ctx, cancel := context.WithCancel(context.Background())
	p := &VmagentPusher{
		ctx:      ctx,
		cancel:   cancel,
		url:      url,
		client:   &http.Client{Timeout: timeout},
		gatherer: gatherer,
		interval: interval,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		pushes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "metrics_server_vmagent_push_total",
			Help: "Count of vmagent push attempts labelled by outcome",
		}, []string{"result"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "metrics_server_vmagent_push_duration_seconds",
			Help:    "Duration of vmagent push HTTP calls",
			Buckets: prometheus.DefBuckets,
		}),
		bytes: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "metrics_server_vmagent_push_bytes",
			Help:    "Size of vmagent push payloads",
			Buckets: prometheus.ExponentialBuckets(256, 4, 8),
		}),
	}
	return p
}

// Flush performs a single synchronous push. Intended for the shutdown path.
func (p *VmagentPusher) Flush() error {
	return p.pushOnce(context.Background())
}

// maxResponseDrain bounds how much of a vmagent response body is read.
const maxResponseDrain = 1 << 20

var errGather = errors.New("gather failed")
var errEncode = errors.New("encode failed")

func (p *VmagentPusher) pushOnce(ctx context.Context) error {
	mfs, err := p.gatherer.Gather()
	if err != nil {
		p.pushes.WithLabelValues("error_gather").Inc()
		log.Errorf("vmagent push: gather failed: %v", err)
		return fmt.Errorf("%w: %v", errGather, err)
	}
	if len(mfs) == 0 {
		return nil
	}
	var buf bytes.Buffer
	enc := expfmt.NewEncoder(&buf, expfmt.NewFormat(expfmt.TypeTextPlain))
	for _, mf := range mfs {
		if err := enc.Encode(mf); err != nil {
			p.pushes.WithLabelValues("error_encode").Inc()
			log.Errorf("vmagent push: encode failed: %v", err)
			return fmt.Errorf("%w: %v", errEncode, err)
		}
	}

	payloadSize := buf.Len()
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, &buf)
	if err != nil {
		p.pushes.WithLabelValues("error_transport").Inc()
		log.Warnf("vmagent push: build request failed: %v", err)
		return err
	}
	req.Header.Set("Content-Type", "text/plain")

	resp, err := p.client.Do(req) // #nosec G704 -- the URL is an operator supplied flag
	p.duration.Observe(time.Since(start).Seconds())
	p.bytes.Observe(float64(payloadSize))
	if err != nil {
		p.pushes.WithLabelValues("error_transport").Inc()
		log.Warnf("vmagent push failed: %v", err)
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseDrain))

	switch {
	case resp.StatusCode >= 500:
		p.pushes.WithLabelValues("error_5xx").Inc()
		log.Warnf("vmagent push: server error %d", resp.StatusCode)
		return fmt.Errorf("vmagent returned %d", resp.StatusCode)
	case resp.StatusCode >= 400:
		p.pushes.WithLabelValues("error_4xx").Inc()
		log.Warnf("vmagent push: client error %d", resp.StatusCode)
		return fmt.Errorf("vmagent returned %d", resp.StatusCode)
	default:
		p.pushes.WithLabelValues("success").Inc()
		return nil
	}
}

// Run drives periodic pushes until Stop is called. Intended as `go p.Run()`.
// Errors from each tick are logged inside pushOnce; this loop never returns
// them.
func (p *VmagentPusher) Run() {
	p.started.Store(true)
	defer close(p.done)
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
			_ = p.pushOnce(p.ctx)
		}
	}
}

// Stop signals Run to exit and waits for it to do so. Safe to call from multiple goroutines.
func (p *VmagentPusher) Stop() {
	p.stopOnce.Do(func() {
		close(p.stop)
		p.cancel()
	})
	// If Run was never started there is nothing to wait for.
	if p.started.Load() {
		<-p.done
	}
}

// Collectors returns the self-metrics maintained by the pusher so that
// callers can register them on their Prometheus registry of choice.
func (p *VmagentPusher) Collectors() []prometheus.Collector {
	return []prometheus.Collector{p.pushes, p.duration, p.bytes}
}
