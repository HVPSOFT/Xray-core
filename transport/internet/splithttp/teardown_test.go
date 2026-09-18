package splithttp

import (
	"context"
	"net"
	"testing"
)

type closeCountingConn struct {
	XmuxConn
	closedAll int
}

func (c *closeCountingConn) IsClosed() bool        { return false }
func (c *closeCountingConn) CloseIdleConnections() {}
func (c *closeCountingConn) CloseAllConnections()  { c.closedAll++ }

func TestCloseGlobalDialersClosesEveryClientAndForgetsTheMap(t *testing.T) {
	conn := &closeCountingConn{}
	manager := NewXmuxManager(XmuxConfig{}, func() XmuxConn { return conn })
	manager.GetXmuxClient(context.Background())

	globalDialerAccess.Lock()
	globalDialerMap = map[dialerConf]*XmuxManager{{}: manager}
	globalDialerAccess.Unlock()

	CloseGlobalDialers()

	if conn.closedAll != 1 {
		t.Fatalf("CloseAllConnections called %d times, want 1", conn.closedAll)
	}
	globalDialerAccess.Lock()
	defer globalDialerAccess.Unlock()
	if globalDialerMap != nil {
		t.Fatal("globalDialerMap still holds the closed managers")
	}
}

type countingNetConn struct {
	net.Conn
	closes int
}

func (c *countingNetConn) Close() error {
	c.closes++
	return nil
}

func TestConnTrackerClosesOnlyWhatIsStillOpen(t *testing.T) {
	var tracker connTracker
	first, second := &countingNetConn{}, &countingNetConn{}

	tracked := tracker.track(first)
	tracker.track(second)

	tracked.Close()
	tracked.Close() // idempotent
	tracker.closeAll()
	tracker.closeAll()

	if first.closes != 1 {
		t.Errorf("closed connection closed %d times, want 1", first.closes)
	}
	if second.closes != 1 {
		t.Errorf("open connection closed %d times by closeAll, want 1", second.closes)
	}
}
