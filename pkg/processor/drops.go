package processor

import (
	"fmt"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

// Reasons for which an event is dropped, the values of the reason label of
// metrics_server_events_dropped_total.
const (
	// DropRegistrationConflict: the metric could not be registered, e.g. the
	// name is already used with other label keys, another type or help text,
	// or the name or a label name is invalid.
	DropRegistrationConflict = "registration_conflict"
	// DropInvalidValue: a counter increment that is negative or NaN.
	DropInvalidValue = "invalid_value"
	// DropInvalidBuckets: an invalid histogram bucket configuration.
	DropInvalidBuckets = "invalid_buckets"
	// DropMalformed: a JSON object that does not decode into an event.
	DropMalformed = "malformed"
	// DropOversized: data larger than MaxPayloadSize.
	DropOversized = "oversized"
	// DropUnknownOp: an op other than inc, set or obs.
	DropUnknownOp = "unknown_op"
	// DropPanic: the event caused a panic while it was applied.
	DropPanic = "panic"
)

var dropReasons = []string{
	DropRegistrationConflict, DropInvalidValue, DropInvalidBuckets, DropMalformed, DropOversized, DropUnknownOp, DropPanic,
}

// dropLogInterval rate-limits the log of dropped events, per reason.
const dropLogInterval = time.Minute

// dropLogger logs at most one message per reason and interval and counts the
// messages it suppressed in between. It is safe for concurrent use.
type dropLogger struct {
	mu       sync.Mutex
	interval time.Duration
	now      func() time.Time
	state    map[string]*dropLogState
}

type dropLogState struct {
	last       time.Time
	suppressed int
}

// allow reports whether a message for reason may be logged now and how many
// messages for it were suppressed since the last one.
func (d *dropLogger) allow(reason string) (bool, int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now
	if d.now != nil {
		now = d.now
	}
	interval := d.interval
	if interval == 0 {
		interval = dropLogInterval
	}
	if d.state == nil {
		d.state = make(map[string]*dropLogState)
	}
	s := d.state[reason]
	if s == nil {
		s = &dropLogState{}
		d.state[reason] = s
	}
	t := now()
	if !s.last.IsZero() && t.Sub(s.last) < interval {
		s.suppressed++
		return false, 0
	}
	n := s.suppressed
	s.last, s.suppressed = t, 0
	return true, n
}

// drop counts an event dropped for reason in metrics_server_events_dropped_total
// and logs it at level, rate-limited per reason.
func (app *App) drop(reason string, level log.Level, format string, args ...any) {
	if app.droppedEvents != nil {
		app.droppedEvents.WithLabelValues(reason).Inc()
	}
	ok, suppressed := app.dropLog.allow(reason)
	if !ok {
		return
	}
	msg := fmt.Sprintf(format, args...)
	if suppressed > 0 {
		msg += fmt.Sprintf(" (%d more dropped for reason %s since the last message)", suppressed, reason)
	}
	log.StandardLogger().Logf(level, "%s; events dropped for reason %s are logged at most every %s, "+
		"all are counted in metrics_server_events_dropped_total", msg, reason, app.dropLogEvery())
}

func (app *App) dropLogEvery() time.Duration {
	if app.dropLog.interval != 0 {
		return app.dropLog.interval
	}
	return dropLogInterval
}
