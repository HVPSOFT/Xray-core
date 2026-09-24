package socks

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	stdnet "net"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

// echoDispatcher answers every UDP flow with what it was sent; closing endLink ends the link
// from the outbound side, as the dns outbound does after its idle timeout.
type echoDispatcher struct {
	endLink chan struct{}
}

func (d *echoDispatcher) Dispatch(ctx context.Context, dest xnet.Destination) (*transport.Link, error) {
	upR, upW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	downR, downW := pipe.New(pipe.WithSizeLimit(64 * 1024))
	go func() {
		for {
			mb, err := upR.ReadMultiBuffer()
			if err != nil {
				return
			}
			downW.WriteMultiBuffer(mb)
		}
	}()
	go func() {
		<-d.endLink
		downW.Close()
	}()
	return &transport.Link{Reader: downR, Writer: upW}, nil
}

func (*echoDispatcher) DispatchLink(context.Context, xnet.Destination, *transport.Link) error {
	return nil
}
func (*echoDispatcher) Start() error      { return nil }
func (*echoDispatcher) Close() error      { return nil }
func (*echoDispatcher) Type() interface{} { return routing.DispatcherType() }

// associate runs a UDP ASSOCIATE against a fresh server and returns the control connection, a UDP
// socket connected to the relay address from the reply, and a channel closed when the server's
// Process returns and it has closed its end of the TCP connection, as the proxyman worker does.
func associate(t *testing.T, d routing.Dispatcher) (stdnet.Conn, *stdnet.UDPConn, <-chan struct{}) {
	t.Helper()
	ln, err := stdnet.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	lnPort := ln.Addr().(*stdnet.TCPAddr).Port

	server := &Server{
		config:        &ServerConfig{UdpEnabled: true},
		policyManager: policy.DefaultManager{},
	}
	processed := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{
			Gateway: xnet.TCPDestination(xnet.LocalHostIP, xnet.Port(lnPort)),
			Tag:     "socks",
		})
		server.Process(ctx, xnet.Network_TCP, conn, d)
		conn.Close()
		close(processed)
	}()

	tcp, err := stdnet.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tcp.Close() })
	tcp.SetDeadline(time.Now().Add(5 * time.Second))

	// No auth, then UDP ASSOCIATE with zeros for the client address, as hev sends it.
	tcp.Write([]byte{5, 1, 0})
	reply := make([]byte, 2)
	if _, err := io.ReadFull(tcp, reply); err != nil || reply[1] != 0 {
		t.Fatalf("method reply %v, %v", reply, err)
	}
	tcp.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
	reply = make([]byte, 10)
	if _, err := io.ReadFull(tcp, reply); err != nil || reply[1] != 0 {
		t.Fatalf("associate reply %v, %v", reply, err)
	}
	relayPort := int(binary.BigEndian.Uint16(reply[8:]))
	if relayPort == 0 || relayPort == lnPort {
		t.Fatalf("association should get a port of its own, got %d (inbound %d)", relayPort, lnPort)
	}

	udp, err := stdnet.DialUDP("udp", nil, &stdnet.UDPAddr{IP: stdnet.IP(reply[4:8]), Port: relayPort})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { udp.Close() })
	return tcp, udp, processed
}

// ping sends a SOCKS5 UDP datagram for 10.0.0.1:53 and reports whether its echo came back.
func ping(udp *stdnet.UDPConn) bool {
	datagram := append([]byte{0, 0, 0, 1, 10, 0, 0, 1, 0, 53}, "ping"...)
	udp.Write(datagram)
	udp.SetReadDeadline(time.Now().Add(time.Second))
	b := make([]byte, 64)
	n, err := udp.Read(b)
	return err == nil && bytes.HasSuffix(b[:n], []byte("ping"))
}

func TestAssociationEndsWithControlConnection(t *testing.T) {
	tcp, udp, processed := associate(t, &echoDispatcher{endLink: make(chan struct{})})
	if !ping(udp) {
		t.Fatal("no echo through the association")
	}

	tcp.Close() // hev drops its session

	select {
	case <-processed:
	case <-time.After(2 * time.Second):
		t.Fatal("association outlived its control connection")
	}
	if ping(udp) {
		t.Fatal("relay socket still answering after the control connection closed")
	}
}

func TestLinkEndClosesControlConnection(t *testing.T) {
	d := &echoDispatcher{endLink: make(chan struct{})}
	tcp, udp, processed := associate(t, d)
	if !ping(udp) {
		t.Fatal("no echo through the association")
	}

	close(d.endLink) // the outbound is done with the flow

	select {
	case <-processed:
	case <-time.After(2 * time.Second):
		t.Fatal("association outlived its link")
	}
	tcp.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := tcp.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("control connection should be closed so hev drops its session, read: %v", err)
	}
}
