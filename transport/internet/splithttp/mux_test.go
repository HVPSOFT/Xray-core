package splithttp_test

import (
	"context"
	"testing"

	. "github.com/xtls/xray-core/transport/internet/splithttp"
)

type fakeRoundTripper struct {
	closedAll  int
	closedIdle int
}

func (f *fakeRoundTripper) IsClosed() bool {
	return false
}

func (f *fakeRoundTripper) CloseIdleConnections() {
	f.closedIdle++
}

func (f *fakeRoundTripper) CloseAllConnections() {
	f.closedAll++
}

func TestMaxConnections(t *testing.T) {
	xmuxConfig := XmuxConfig{
		MaxConnections: &RangeConfig{From: 4, To: 4},
	}

	xmuxManager := NewXmuxManager(xmuxConfig, func() XmuxConn {
		return &fakeRoundTripper{}
	})

	xmuxClients := make(map[interface{}]struct{})
	for i := 0; i < 8; i++ {
		xmuxClients[xmuxManager.GetXmuxClient(context.Background())] = struct{}{}
	}

	if len(xmuxClients) != 4 {
		t.Error("did not get 4 distinct clients, got ", len(xmuxClients))
	}
}

func TestCMaxReuseTimes(t *testing.T) {
	xmuxConfig := XmuxConfig{
		CMaxReuseTimes: &RangeConfig{From: 2, To: 2},
	}

	xmuxManager := NewXmuxManager(xmuxConfig, func() XmuxConn {
		return &fakeRoundTripper{}
	})

	xmuxClients := make(map[interface{}]struct{})
	for i := 0; i < 64; i++ {
		xmuxClients[xmuxManager.GetXmuxClient(context.Background())] = struct{}{}
	}

	if len(xmuxClients) != 32 {
		t.Error("did not get 32 distinct clients, got ", len(xmuxClients))
	}
}

func TestMaxConcurrency(t *testing.T) {
	xmuxConfig := XmuxConfig{
		MaxConcurrency: &RangeConfig{From: 2, To: 2},
	}

	xmuxManager := NewXmuxManager(xmuxConfig, func() XmuxConn {
		return &fakeRoundTripper{}
	})

	xmuxClients := make(map[interface{}]struct{})
	for i := 0; i < 64; i++ {
		xmuxClient := xmuxManager.GetXmuxClient(context.Background())
		xmuxClient.OpenUsage.Add(1)
		xmuxClients[xmuxClient] = struct{}{}
	}

	if len(xmuxClients) != 32 {
		t.Error("did not get 32 distinct clients, got ", len(xmuxClients))
	}
}

func TestEvictionClosesIdleConnections(t *testing.T) {
	xmuxConfig := XmuxConfig{
		MaxConcurrency:   &RangeConfig{From: 1, To: 1},
		HMaxRequestTimes: &RangeConfig{From: 1, To: 1},
	}

	conns := make([]*fakeRoundTripper, 0)
	xmuxManager := NewXmuxManager(xmuxConfig, func() XmuxConn {
		conn := &fakeRoundTripper{}
		conns = append(conns, conn)
		return conn
	})

	// spend each client's single request, then dial again so the manager evicts it
	first := xmuxManager.GetXmuxClient(context.Background())
	first.LeftRequests.Add(-1)
	xmuxManager.GetXmuxClient(context.Background())

	if len(conns) != 2 {
		t.Fatal("expected a replacement client, got ", len(conns))
	}
	if conns[0].closedIdle == 0 {
		t.Error("evicted client was dropped without closing its connections")
	}
}

func TestEvictionDefersCloseWhileInUse(t *testing.T) {
	xmuxConfig := XmuxConfig{
		MaxConcurrency:   &RangeConfig{From: 1, To: 1},
		HMaxRequestTimes: &RangeConfig{From: 1, To: 1},
	}

	conns := make([]*fakeRoundTripper, 0)
	xmuxManager := NewXmuxManager(xmuxConfig, func() XmuxConn {
		conn := &fakeRoundTripper{}
		conns = append(conns, conn)
		return conn
	})

	// a client that is still serving a session gets evicted, but has to keep being swept
	// until that session ends
	first := xmuxManager.GetXmuxClient(context.Background())
	first.OpenUsage.Add(1)
	first.LeftRequests.Add(-1)
	xmuxManager.GetXmuxClient(context.Background())

	closedWhileBusy := conns[0].closedIdle
	xmuxManager.GetXmuxClient(context.Background())
	if conns[0].closedIdle <= closedWhileBusy {
		t.Error("busy evicted client was not swept again")
	}

	first.OpenUsage.Add(-1)
	xmuxManager.GetXmuxClient(context.Background())
	sweptAfterRelease := conns[0].closedIdle
	xmuxManager.GetXmuxClient(context.Background())
	if conns[0].closedIdle != sweptAfterRelease {
		t.Error("released client is still being swept, it should have been dropped")
	}
}

func TestDefault(t *testing.T) {
	xmuxConfig := XmuxConfig{}

	xmuxManager := NewXmuxManager(xmuxConfig, func() XmuxConn {
		return &fakeRoundTripper{}
	})

	xmuxClients := make(map[interface{}]struct{})
	for i := 0; i < 64; i++ {
		xmuxClient := xmuxManager.GetXmuxClient(context.Background())
		xmuxClient.OpenUsage.Add(1)
		xmuxClients[xmuxClient] = struct{}{}
	}

	if len(xmuxClients) != 1 {
		t.Error("did not get 1 distinct clients, got ", len(xmuxClients))
	}
}
