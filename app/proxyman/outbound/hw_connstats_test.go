package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	xerrors "github.com/xtls/xray-core/common/errors"
	xnet "github.com/xtls/xray-core/common/net"
)

func dest(ip string) xnet.Destination { return xnet.TCPDestination(xnet.ParseAddress(ip), 443) }

func readStats(t *testing.T) map[string]any {
	var m map[string]any
	if err := json.Unmarshal([]byte(ConnStatsJSON()), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestConnStats(t *testing.T) {
	ResetConnStats()
	h := &Handler{} // nil proxy: not one of the excluded outbounds
	dial := func(c net.Conn, err error) net.Conn { return hwDialEnd(hwDialStart(h, dest("1.2.3.4")), c, err) }

	// dial failure
	dial(nil, syscall.ECONNREFUSED)

	// ok: server answers
	c1, s1 := net.Pipe()
	tc := dial(c1, nil)
	go func() { buf := make([]byte, 5); io.ReadFull(s1, buf); s1.Write([]byte("hi")) }()
	tc.Write([]byte("hello"))
	buf := make([]byte, 2)
	if _, err := io.ReadFull(tc, buf); err != nil {
		t.Fatal(err)
	}
	tc.Close()

	// closed before any answer: not counted (cannot tell dead from slow)
	c2, _ := net.Pipe()
	dial(c2, nil).Close()

	m := readStats(t)
	if m["conn_ok_cnt"].(float64) != 1 || m["conn_fail_cnt"].(float64) != 1 {
		t.Fatalf("counts: %v", m)
	}
	if m["tx"].(float64) != 5 || m["rx"].(float64) != 2 {
		t.Fatalf("bytes: %v", m)
	}
	if m["first_ok_ms"].(float64) < 0 || m["fail_kind"] != "refused" {
		t.Fatalf("first_ok/fail_kind: %v", m)
	}

	ResetConnStats()
	m = readStats(t)
	if m["conn_ok_cnt"].(float64) != 0 || m["first_ok_ms"].(float64) != -1 || m["tx"].(float64) != 0 {
		t.Fatalf("reset: %v", m)
	}
}

func TestFailKind(t *testing.T) {
	cases := map[error]string{
		io.EOF:                   "eof",
		context.DeadlineExceeded: "timeout",
		context.Canceled:         "timeout",
		syscall.ECONNREFUSED:     "refused",
		syscall.ECONNRESET:       "reset",
		errors.New("REALITY: processed invalid connection"): "tls",
		errors.New("tls: handshake failure"):                "tls",
		errors.New("dial tcp 1.2.3.4:443: i/o timeout"):     "timeout",
		errors.New("something else"):                        "other",
	}
	for err, want := range cases {
		if got := failKind(err); got != want {
			t.Errorf("%v: %s, want %s", err, got, want)
		}
	}
}

func TestDialStage(t *testing.T) {
	ResetConnStats()
	h := &Handler{}
	end := func(up bool, err error) string {
		d := hwDialStart(h, dest("1.2.3.4"))
		if up {
			d.socketUp()
		}
		hwDialEnd(d, nil, err)
		return hwStats.failKind
	}
	cases := []struct {
		up   bool
		err  error
		want string
	}{
		{false, xerrors.New("failed to dial to dest").Base(&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}), "refused"},
		{false, context.Canceled, "timeout"},                             // SYN unanswered, the app gave up
		{true, context.Canceled, "tls"},                                  // socket up, gave up waiting for the server hello
		{true, &net.OpError{Op: "read", Err: syscall.ECONNRESET}, "tls"}, // RST after ClientHello
		{true, io.EOF, "tls"},
	}
	for _, c := range cases {
		if got := end(c.up, c.err); !strings.HasPrefix(got, c.want) {
			t.Errorf("up=%v %v: %s, want %s", c.up, c.err, got, c.want)
		}
	}

	// a handshake hanging on a connected socket shows up in the snapshot
	ResetConnStats()
	d := hwDialStart(h, dest("1.2.3.4"))
	d.socketUp()
	d.start = time.Now().Add(-hungHandshake - time.Second)
	hwStats.start = d.start
	m := readStats(t)
	if m["conn_fail_cnt"].(float64) != 1 || m["fail_kind"] != "tls" {
		t.Fatalf("hung: %v", m)
	}
	hwDialEnd(d, nil, context.Canceled) // ends: counted once, not as hung any more
	if readStats(t)["conn_fail_cnt"].(float64) != 1 {
		t.Fatalf("double count: %v", readStats(t))
	}
}

// A balancer config: every endpoint is dialed (observatory probes too), and each
// gets its own counters in "eps"; a dead one shows up even when the attempt is ok.
func TestConnStatsPerEndpoint(t *testing.T) {
	ResetConnStats()
	h := &Handler{}
	dial := func(ip string, c net.Conn, err error) net.Conn { return hwDialEnd(hwDialStart(h, dest(ip)), c, err) }

	dial("10.0.0.1", nil, syscall.ETIMEDOUT)
	dial("10.0.0.1", nil, syscall.ETIMEDOUT)
	c, s := net.Pipe()
	tc := dial("10.0.1.1", c, nil)
	go func() { s.Write([]byte("hello")) }()
	buf := make([]byte, 5)
	if _, err := io.ReadFull(tc, buf); err != nil {
		t.Fatal(err)
	}
	// a handshake hanging on the dead one is counted there, not on the live one
	d := hwDialStart(h, dest("10.0.0.1"))
	d.socketUp()
	d.start = time.Now().Add(-hungHandshake - time.Second)
	hwStats.start = d.start

	m := readStats(t)
	eps, _ := json.Marshal(m["eps"])
	want := `[{"addr":"10.0.0.1","fail":3,"kind":"tls","ok":0,"rx":0},{"addr":"10.0.1.1","fail":0,"kind":"","ok":1,"rx":5}]`
	if string(eps) != want {
		t.Fatalf("eps: %s\nwant %s", eps, want)
	}
	if m["conn_ok_cnt"].(float64) != 1 || m["conn_fail_cnt"].(float64) != 3 {
		t.Fatalf("totals: %v", m)
	}
	hwDialEnd(d, nil, context.Canceled)

	// the next attempt starts with no endpoints; a connection of the old one no longer counts per endpoint
	ResetConnStats()
	go func() { s.Write([]byte("x")) }()
	if _, err := io.ReadFull(tc, buf[:1]); err != nil {
		t.Fatal(err)
	}
	if m := readStats(t); len(m["eps"].([]any)) != 0 {
		t.Fatalf("after reset: %v", m["eps"])
	}
}
