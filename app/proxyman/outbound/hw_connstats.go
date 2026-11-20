package outbound

// HitWave: connection statistics for the proxy outbound, per connection attempt
// (spec «Статистика подключений»: conn_ok_cnt, conn_fail_cnt, first_ok_ms,
// fail_kind, tx, rx). The app resets them when an attempt starts and reads them
// for start_result.
//
// A connection to the server counts as ok on the first bytes read back from it:
// that is the transport handshake (TLS/REALITY/WS/XHTTP) plus the proxy
// protocol answering, whatever the transport does lazily. It counts as failed
// when the dial errors or the connection ends before any byte came back.
// tx/rx are the bytes of those connections as the transport hands them to the
// proxy protocol: after TLS/REALITY/WS handshakes that happen inside Dial, so
// close to xray's statsOutbound uplink/downlink, without handshake overhead.

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type connStats struct {
	mu        sync.Mutex
	start     time.Time
	ok, fail  int64
	firstOkMs int64
	failKind  string
	tx, rx    atomic.Int64
}

var hwStats = &connStats{start: time.Now(), firstOkMs: -1}

// ResetConnStats starts a new attempt: counters to zero, time base to now.
func ResetConnStats() {
	hwStats.mu.Lock()
	hwStats.start, hwStats.ok, hwStats.fail, hwStats.firstOkMs, hwStats.failKind = time.Now(), 0, 0, -1, ""
	hwStats.tx.Store(0)
	hwStats.rx.Store(0)
	hwStats.mu.Unlock()
}

// ConnStatsJSON: {"tx":..,"rx":..,"conn_ok_cnt":..,"conn_fail_cnt":..,"first_ok_ms":..,"fail_kind":".."}
func ConnStatsJSON() string {
	hwStats.mu.Lock()
	fail, kind := hwStats.fail, hwStats.failKind
	hung := hungHandshakes(hwStats.start)
	if hung > 0 {
		fail, kind = fail+hung, "tls"
	}
	m := map[string]any{
		"tx": hwStats.tx.Load(), "rx": hwStats.rx.Load(),
		"conn_ok_cnt": hwStats.ok, "conn_fail_cnt": fail,
		"first_ok_ms": hwStats.firstOkMs, "fail_kind": kind,
	}
	hwStats.mu.Unlock()
	b, _ := json.Marshal(m)
	return string(b)
}

func (s *connStats) okNow() {
	s.mu.Lock()
	s.ok++
	if s.firstOkMs < 0 {
		s.firstOkMs = time.Since(s.start).Milliseconds()
	}
	s.mu.Unlock()
}

func (s *connStats) failNow(err error, kind string) {
	if kind == "other" {
		errors.LogWarning(context.Background(), "conn stats: unclassified dial/read error: ", err)
	}
	s.mu.Lock()
	s.fail++
	s.failKind = kind
	s.mu.Unlock()
}

// failKind maps a dial/read error to timeout, refused, reset, tls, eof, other.
// xray wraps errors in its own type (Unwrap works) but transports also format
// them into strings, so the text is checked too.
func failKind(err error) string {
	if err == nil || stderrors.Is(err, io.EOF) || stderrors.Is(err, io.ErrUnexpectedEOF) {
		return "eof"
	}
	var ne interface{ Timeout() bool }
	// Canceled: whoever asked for the connection gave up before the server
	// answered (the system dialer waits 16 s, apps usually less) — a timeout.
	if stderrors.Is(err, context.Canceled) || stderrors.Is(err, context.DeadlineExceeded) || stderrors.Is(err, syscall.ETIMEDOUT) || (stderrors.As(err, &ne) && ne.Timeout()) {
		return "timeout"
	}
	if stderrors.Is(err, syscall.ECONNREFUSED) {
		return "refused"
	}
	if stderrors.Is(err, syscall.ECONNRESET) || stderrors.Is(err, syscall.EPIPE) {
		return "reset"
	}
	s := strings.ToLower(err.Error())
	switch {
	case strings.Contains(s, "timeout") || strings.Contains(s, "timed out") || strings.Contains(s, "deadline") || strings.Contains(s, "canceled"):
		return "timeout"
	case strings.Contains(s, "refused"):
		return "refused"
	case strings.Contains(s, "reset by peer") || strings.Contains(s, "broken pipe"):
		return "reset"
	case strings.Contains(s, "tls") || strings.Contains(s, "reality") || strings.Contains(s, "x509") || strings.Contains(s, "certificate"):
		return "tls"
	case strings.Contains(s, "eof"):
		return "eof"
	}
	return "other"
}

// isProxyOutbound: everything except outbounds that do not talk to our server.
func isProxyOutbound(h *Handler) bool {
	t := fmt.Sprintf("%T", h.proxy)
	for _, s := range []string{"freedom.", "blackhole.", "dns.", "loopback."} {
		if strings.Contains(t, s) {
			return false
		}
	}
	return true
}

// One dial of the proxy outbound, from handler.Dial until internet.Dial returns.
type dialState struct {
	start time.Time
	up    atomic.Bool // the TCP (or UDP) socket is connected
}

func (d *dialState) socketUp() { d.up.Store(true) }

var inflight = struct {
	sync.Mutex
	m map[*dialState]struct{}
}{m: map[*dialState]struct{}{}}

// hwDialStart registers a dial of a proxy outbound; nil for direct/blackhole/dns.
func hwDialStart(h *Handler) *dialState {
	if !isProxyOutbound(h) {
		return nil
	}
	d := &dialState{start: time.Now()}
	inflight.Lock()
	inflight.m[d] = struct{}{}
	inflight.Unlock()
	return d
}

// hwDialEnd records how the dial ended and wraps a live connection. A dial that
// failed after its socket was up failed in the TLS/REALITY/WS handshake: the
// address answers and the handshake is what got killed (DPI on SNI/protocol,
// or a broken server) — "tls". Before that it keeps the socket's own kind:
// timeout (no answer to SYN), refused, reset.
func hwDialEnd(d *dialState, conn stat.Connection, err error) stat.Connection {
	if d == nil {
		return conn
	}
	inflight.Lock()
	delete(inflight.m, d)
	inflight.Unlock()
	if err != nil || conn == nil {
		kind := failKind(err)
		if d.up.Load() {
			kind = "tls"
		}
		hwStats.failNow(err, kind)
		return conn
	}
	return &trackedConn{Connection: conn}
}

// A handshake that has been hanging this long on a connected socket counts as
// failed in a snapshot: a DPI drop after the ClientHello never ends on its own
// before start_result is due.
const hungHandshake = 5 * time.Second

func hungHandshakes(since time.Time) int64 {
	inflight.Lock()
	defer inflight.Unlock()
	var n int64
	for d := range inflight.m {
		if d.up.Load() && !d.start.Before(since) && time.Since(d.start) > hungHandshake {
			n++
		}
	}
	return n
}

type trackedConn struct {
	stat.Connection
	state atomic.Int32 // 0 pending, 1 ok, 2 failed
}

func (c *trackedConn) Read(b []byte) (int, error) {
	n, err := c.Connection.Read(b)
	if n > 0 {
		hwStats.rx.Add(int64(n))
		if c.state.CompareAndSwap(0, 1) {
			hwStats.okNow()
		}
	} else if err != nil && c.state.CompareAndSwap(0, 2) {
		hwStats.failNow(err, failKind(err))
	}
	return n, err
}

func (c *trackedConn) Write(b []byte) (int, error) {
	n, err := c.Connection.Write(b)
	hwStats.tx.Add(int64(n))
	if err != nil && n == 0 && c.state.CompareAndSwap(0, 2) {
		hwStats.failNow(err, failKind(err))
	}
	return n, err
}
