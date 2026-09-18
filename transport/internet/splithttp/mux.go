package splithttp

import (
	"context"
	"crypto/rand"
	"math"
	"math/big"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

// drainGrace bounds how long an evicted-but-still-busy client is tracked. Its usage counter
// should reach zero long before this; the deadline only stops a client whose counter never
// settles from being retained forever.
const drainGrace = 5 * time.Minute

type XmuxConn interface {
	IsClosed() bool
	// CloseIdleConnections releases the underlying connections that have no request in
	// flight. Evicting a client from the manager only drops the reference: the read loop
	// of a live connection keeps the whole transport reachable, so without this the
	// connection survives until its idle timeout fires minutes later.
	CloseIdleConnections()
	// CloseAllConnections closes the busy ones too. Only for tearing the client down.
	CloseAllConnections()
}

type XmuxClient struct {
	XmuxConn     XmuxConn
	OpenUsage    atomic.Int32
	leftUsage    int32
	LeftRequests atomic.Int32
	UnreusableAt time.Time
	drainUntil   time.Time
}

type XmuxManager struct {
	xmuxConfig  XmuxConfig
	concurrency int32
	connections int32
	newConnFunc func() XmuxConn
	xmuxClients []*XmuxClient
	// evicted clients that still had open usage when they were removed, kept only until
	// their connections can be closed
	draining []*XmuxClient
}

func NewXmuxManager(xmuxConfig XmuxConfig, newConnFunc func() XmuxConn) *XmuxManager {
	return &XmuxManager{
		xmuxConfig:  xmuxConfig,
		concurrency: xmuxConfig.GetNormalizedMaxConcurrency().rand(),
		connections: xmuxConfig.GetNormalizedMaxConnections().rand(),
		newConnFunc: newConnFunc,
		xmuxClients: make([]*XmuxClient, 0),
	}
}

// evict retires a client. Idle connections go away immediately; a client that is still in
// use is parked in draining so its connections are released once the last session ends.
func (m *XmuxManager) evict(xmuxClient *XmuxClient) {
	xmuxClient.XmuxConn.CloseIdleConnections()
	if xmuxClient.OpenUsage.Load() > 0 && !xmuxClient.XmuxConn.IsClosed() {
		xmuxClient.drainUntil = time.Now().Add(drainGrace)
		m.draining = append(m.draining, xmuxClient)
	}
}

func (m *XmuxManager) drain() { // when locking
	for i := 0; i < len(m.draining); {
		xmuxClient := m.draining[i]
		xmuxClient.XmuxConn.CloseIdleConnections()
		if xmuxClient.OpenUsage.Load() <= 0 || xmuxClient.XmuxConn.IsClosed() ||
			time.Now().After(xmuxClient.drainUntil) {
			m.draining = append(m.draining[:i], m.draining[i+1:]...)
		} else {
			i++
		}
	}
}

// Close tears down every client, in use or draining, and forgets them. The manager must not
// be used afterwards; CloseGlobalDialers drops it from the map before calling this.
func (m *XmuxManager) Close() {
	for _, xmuxClient := range m.xmuxClients {
		xmuxClient.XmuxConn.CloseAllConnections()
	}
	for _, xmuxClient := range m.draining {
		xmuxClient.XmuxConn.CloseAllConnections()
	}
	m.xmuxClients = nil
	m.draining = nil
}

func (m *XmuxManager) newXmuxClient() *XmuxClient {
	xmuxClient := &XmuxClient{
		XmuxConn:  m.newConnFunc(),
		leftUsage: -1,
	}
	if x := m.xmuxConfig.GetNormalizedCMaxReuseTimes().rand(); x > 0 {
		xmuxClient.leftUsage = x - 1
	}
	xmuxClient.LeftRequests.Store(math.MaxInt32)
	if x := m.xmuxConfig.GetNormalizedHMaxRequestTimes().rand(); x > 0 {
		xmuxClient.LeftRequests.Store(x)
	}
	if x := m.xmuxConfig.GetNormalizedHMaxReusableSecs().rand(); x > 0 {
		xmuxClient.UnreusableAt = time.Now().Add(time.Duration(x) * time.Second)
	}
	m.xmuxClients = append(m.xmuxClients, xmuxClient)
	return xmuxClient
}

func (m *XmuxManager) GetXmuxClient(ctx context.Context) *XmuxClient { // when locking
	m.drain()

	for i := 0; i < len(m.xmuxClients); {
		xmuxClient := m.xmuxClients[i]
		if xmuxClient.XmuxConn.IsClosed() ||
			xmuxClient.leftUsage == 0 ||
			xmuxClient.LeftRequests.Load() <= 0 ||
			(xmuxClient.UnreusableAt != time.Time{} && time.Now().After(xmuxClient.UnreusableAt)) {
			errors.LogDebug(ctx, "XMUX: removing xmuxClient, IsClosed() = ", xmuxClient.XmuxConn.IsClosed(),
				", OpenUsage = ", xmuxClient.OpenUsage.Load(),
				", leftUsage = ", xmuxClient.leftUsage,
				", LeftRequests = ", xmuxClient.LeftRequests.Load(),
				", UnreusableAt = ", xmuxClient.UnreusableAt)
			m.xmuxClients = append(m.xmuxClients[:i], m.xmuxClients[i+1:]...)
			m.evict(xmuxClient)
		} else {
			i++
		}
	}

	if len(m.xmuxClients) == 0 {
		errors.LogDebug(ctx, "XMUX: creating xmuxClient because xmuxClients is empty")
		return m.newXmuxClient()
	}

	if m.connections > 0 && len(m.xmuxClients) < int(m.connections) {
		errors.LogDebug(ctx, "XMUX: creating xmuxClient because maxConnections was not hit, xmuxClients = ", len(m.xmuxClients))
		return m.newXmuxClient()
	}

	xmuxClients := make([]*XmuxClient, 0)
	if m.concurrency > 0 {
		for _, xmuxClient := range m.xmuxClients {
			if xmuxClient.OpenUsage.Load() < m.concurrency {
				xmuxClients = append(xmuxClients, xmuxClient)
			}
		}
	} else {
		xmuxClients = m.xmuxClients
	}

	if len(xmuxClients) == 0 {
		errors.LogDebug(ctx, "XMUX: creating xmuxClient because maxConcurrency was hit, xmuxClients = ", len(m.xmuxClients))
		return m.newXmuxClient()
	}

	i, _ := rand.Int(rand.Reader, big.NewInt(int64(len(xmuxClients))))
	xmuxClient := xmuxClients[i.Int64()]
	if xmuxClient.leftUsage > 0 {
		xmuxClient.leftUsage -= 1
	}
	return xmuxClient
}
