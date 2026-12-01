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

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

// Version is the metrics-server version, set at build time with
// -ldflags "-X github.com/tentens-tech/metrics-server/pkg/pusher.Version=v1.2.3".
// It is sent in the User-Agent of remote write pushes.
var Version = "dev"

// remoteWriteUserAgent is the User-Agent of remote write pushes, which the
// specification requires. Text pushes keep Go's default User-Agent.
func remoteWriteUserAgent() string { return "metrics-server/" + Version }

// Remote write retry policy: a push answered with 5xx or 429, or failing in
// transport, is sent again up to retryAttempts times in total, waiting
// retryBackoff, then twice as long, and so on, as long as the push stays
// within its time budget (the push interval, or the timeout for Flush).
const (
	defaultRetryAttempts = 3
	defaultRetryBackoff  = 500 * time.Millisecond
)

// labelWarnInterval rate-limits the warning about dropped labels.
const labelWarnInterval = time.Minute

// VmagentPusher periodically pushes the metrics of a Gatherer to a push URL in
// the text exposition format (vmagent import, Pushgateway) or as Prometheus
// remote write 1.0 (Prometheus, VictoriaMetrics, Mimir, Thanos, ...).
type VmagentPusher struct {
	url      string
	format   Format
	now      func() time.Time
	client   *http.Client
	gatherer prometheus.Gatherer
	interval time.Duration
	timeout  time.Duration
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	started  atomic.Bool
	ctx      context.Context
	cancel   context.CancelFunc

	retryAttempts int
	retryBackoff  time.Duration

	// mu serialises pushes, so that sent stays consistent between Run and
	// Flush.
	mu sync.Mutex
	// sent holds the series of the last successful remote write push; a
	// series that is gone from the next push gets a stale marker.
	sent          seriesSet
	lastLabelWarn time.Time

	pushes   *prometheus.CounterVec
	retries  prometheus.Counter
	duration prometheus.Histogram
	bytes    prometheus.Histogram
}

// Option configures a VmagentPusher.
type Option func(*VmagentPusher)

// WithFormat sets the push format. FormatAuto is resolved against the URL
// with ResolveFormat. The default is FormatText.
func WithFormat(f Format) Option {
	return func(p *VmagentPusher) { p.format = f }
}

// NewVmagentPusher returns a pusher that POSTs the metrics of gatherer to url
// every interval. By default it uses the text exposition format, see
// WithFormat.
func NewVmagentPusher(url string, interval, timeout time.Duration, gatherer prometheus.Gatherer, opts ...Option) *VmagentPusher {
	ctx, cancel := context.WithCancel(context.Background())
	p := &VmagentPusher{
		ctx:      ctx,
		cancel:   cancel,
		url:      url,
		format:   FormatText,
		now:      time.Now,
		client:   &http.Client{Timeout: timeout, CheckRedirect: checkRedirect},
		gatherer: gatherer,
		interval: interval,
		timeout:  timeout,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),

		retryAttempts: defaultRetryAttempts,
		retryBackoff:  defaultRetryBackoff,

		pushes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "metrics_server_vmagent_push_total",
			Help: "Count of vmagent pushes labelled by outcome; a retried push is counted once, with its final outcome",
		}, []string{"result"}),
		retries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "metrics_server_vmagent_push_retries_total",
			Help: "Count of remote write push retries after a 5xx, 429 or transport error",
		}),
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
	for _, opt := range opts {
		opt(p)
	}
	p.format = ResolveFormat(p.format, url)
	return p
}

// checkRedirect follows only redirects that keep the request method, i.e.
// 307 and 308, which resend the POST body. On 301, 302 and 303 net/http would
// turn the POST into a body-less GET, whose 2xx answer would be mistaken for
// a successful push; the 3xx response is returned instead and counted as an
// error.
func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	if req.Method != via[0].Method {
		return http.ErrUseLastResponse
	}
	return nil
}

// Format returns the wire format used for pushes; never FormatAuto.
func (p *VmagentPusher) Format() Format {
	return p.format
}

// Flush performs a single synchronous push. Intended for the shutdown path:
// remote write retries are bounded by the push timeout instead of the
// interval.
func (p *VmagentPusher) Flush() error {
	return p.pushOnce(context.Background(), p.timeout)
}

// maxResponseDrain bounds how much of a vmagent response body is read.
const maxResponseDrain = 1 << 20

var errGather = errors.New("gather failed")
var errEncode = errors.New("encode failed")
var errBuildRequest = errors.New("build request failed")

// pushOnce gathers, encodes and sends one push. Remote write pushes that fail
// with a retryable error are resent, unchanged, within budget.
func (p *VmagentPusher) pushOnce(ctx context.Context, budget time.Duration) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	mfs, err := p.gatherer.Gather()
	if err != nil {
		p.pushes.WithLabelValues("error_gather").Inc()
		log.Errorf("vmagent push: gather failed: %v", err)
		return fmt.Errorf("%w: %v", errGather, err)
	}
	// With remote write, a push without metrics still carries the stale
	// markers of the series sent last time.
	if len(mfs) == 0 && (p.format != FormatRemoteWrite || len(p.sent) == 0) {
		return nil
	}
	body, keys, err := p.encode(mfs)
	if err != nil {
		p.pushes.WithLabelValues("error_encode").Inc()
		log.Errorf("vmagent push: encode failed: %v", err)
		return fmt.Errorf("%w: %v", errEncode, err)
	}
	p.bytes.Observe(float64(len(body)))

	start := time.Now()
	deadline := start.Add(budget)
	for attempt := 1; ; attempt++ {
		code, err := p.send(ctx, body, attempt > 1, deadline)
		if !p.retryable(ctx, code, err) || attempt >= p.retryAttempts {
			return p.result(code, err, keys)
		}
		wait := p.retryBackoff << (attempt - 1)
		if time.Now().Add(wait).After(deadline) {
			return p.result(code, err, keys)
		}
		if err != nil {
			log.Warnf("vmagent push failed: %v; retrying in %s", err, wait)
		} else {
			log.Warnf("vmagent push: server returned %d; retrying in %s", code, wait)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return p.result(code, err, keys)
		case <-t.C:
		}
		p.retries.Inc()
	}
}

// send POSTs body once and returns the HTTP status code. Retries are bound
// to deadline, so a retried push does not overrun its budget.
func (p *VmagentPusher) send(ctx context.Context, body []byte, retry bool, deadline time.Time) (int, error) {
	if retry {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errBuildRequest, err)
	}
	if p.format == FormatRemoteWrite {
		req.Header.Set("User-Agent", remoteWriteUserAgent())
		req.Header.Set("Content-Type", remoteWriteContentType)
		req.Header.Set("Content-Encoding", remoteWriteEncoding)
		req.Header.Set("X-Prometheus-Remote-Write-Version", remoteWriteVersion)
	} else {
		req.Header.Set("Content-Type", "text/plain")
	}

	start := time.Now()
	resp, err := p.client.Do(req) // #nosec G704 -- the URL is an operator supplied flag
	p.duration.Observe(time.Since(start).Seconds())
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseDrain))
	return resp.StatusCode, nil
}

// retryable reports whether a remote write push may be resent: transport
// errors (unless ctx is done), 5xx and 429. Other 4xx are permanent. Text
// pushes are never retried: they are full snapshots without timestamps, so
// the next push carries the same data anyway.
func (p *VmagentPusher) retryable(ctx context.Context, code int, err error) bool {
	if p.format != FormatRemoteWrite || ctx.Err() != nil {
		return false
	}
	if err != nil {
		return !errors.Is(err, errBuildRequest)
	}
	return code >= 500 || code == http.StatusTooManyRequests
}

// result counts and logs the outcome of a push. Only 2xx is a success. After
// a successful remote write push the sent series become keys, which forgets
// the series that just got their stale markers.
func (p *VmagentPusher) result(code int, err error, keys seriesSet) error {
	if err != nil {
		p.pushes.WithLabelValues("error_transport").Inc()
		log.Warnf("vmagent push failed: %v", err)
		return err
	}
	switch {
	case code >= 200 && code < 300:
		p.pushes.WithLabelValues("success").Inc()
		if p.format == FormatRemoteWrite {
			p.sent = keys
		}
		return nil
	case code >= 500:
		p.pushes.WithLabelValues("error_5xx").Inc()
		log.Warnf("vmagent push: server error %d", code)
	case code >= 400:
		p.pushes.WithLabelValues("error_4xx").Inc()
		log.Warnf("vmagent push: client error %d", code)
	default:
		// 3xx: a redirect that was not followed, see checkRedirect. net/http
		// handles 1xx itself.
		p.pushes.WithLabelValues("error_3xx").Inc()
		log.Warnf("vmagent push: unexpected status %d, redirects are only followed with 307 and 308", code)
	}
	return fmt.Errorf("vmagent returned %d", code)
}

// encode serialises mfs in the configured format. Remote write payloads are
// snappy block compressed and include stale markers for the series of the
// last successful push that are gone; keys are the series of this payload.
func (p *VmagentPusher) encode(mfs []*dto.MetricFamily) ([]byte, seriesSet, error) {
	if p.format == FormatRemoteWrite {
		e := newTrackingEncoder(p.now().UnixMilli())
		if err := e.families(mfs); err != nil {
			return nil, nil, err
		}
		if n := e.staleMarkers(p.sent); n > 0 {
			log.Debugf("vmagent push: %d stale markers", n)
		}
		p.warnDroppedLabels(e.drops)
		return snappy.Encode(nil, e.buf), e.keys, nil
	}
	var buf bytes.Buffer
	enc := expfmt.NewEncoder(&buf, expfmt.NewFormat(expfmt.TypeTextPlain))
	for _, mf := range mfs {
		if err := enc.Encode(mf); err != nil {
			return nil, nil, err
		}
	}
	return buf.Bytes(), nil, nil
}

// warnDroppedLabels logs labels the remote write encoder had to drop, at most
// once per labelWarnInterval.
func (p *VmagentPusher) warnDroppedLabels(d labelDrops) {
	if d.total() == 0 && d.series == 0 {
		return
	}
	now := time.Now()
	if !p.lastLabelWarn.IsZero() && now.Sub(p.lastLabelWarn) < labelWarnInterval {
		return
	}
	p.lastLabelWarn = now
	log.Warnf("remote write: dropped %d labels not allowed by the specification (%d invalid names, "+
		"%d invalid UTF-8 values, %d duplicate names), e.g. %q, and %d samples whose series became a duplicate; "+
		"this warning is shown at most every %s",
		d.total(), d.invalidName, d.invalidValue, d.duplicate, d.example, d.series, labelWarnInterval)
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
			_ = p.pushOnce(p.ctx, p.interval)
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
	return []prometheus.Collector{p.pushes, p.retries, p.duration, p.bytes}
}
