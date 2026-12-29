package socks

// Integration tests for SOCKS5 UDP ASSOCIATE on the current (upstream) relay:
// every association gets its own UDP socket (TempUDPConn) and is tied to the
// lifetime of the control TCP connection and of the outbound link serving it.

import (
	"bytes"
	"context"
	"encoding/binary"
	goerrors "errors"
	"io"
	gonet "net"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

// assocTestWait is the deadline for every step of these tests. All steps are
// loopback local and finish in milliseconds, the deadline only turns a stuck
// association into a failed test instead of a hung one.
const assocTestWait = 5 * time.Second

// assocTestDispatcher hands the SOCKS inbound a single link whose ends the test
// keeps, so the test sees what the inbound relays to the outbound and can end
// the link the way a real outbound does when it is done with it.
type assocTestDispatcher struct {
	link *transport.Link

	// fromOutbound is written by the test with what the outbound would send back;
	// the inbound reads it through link.Reader.
	fromOutbound *pipe.Writer
	// toOutbound is read by the test with what the inbound relays to the outbound;
	// the inbound writes it through link.Writer.
	toOutbound *pipe.Reader

	dispatched chan net.Destination
}

func newAssocTestDispatcher() *assocTestDispatcher {
	linkReader, fromOutbound := pipe.New()
	toOutbound, linkWriter := pipe.New()
	return &assocTestDispatcher{
		link:         &transport.Link{Reader: linkReader, Writer: linkWriter},
		fromOutbound: fromOutbound,
		toOutbound:   toOutbound,
		dispatched:   make(chan net.Destination, 8),
	}
}

func (*assocTestDispatcher) Type() interface{} { return routing.DispatcherType() }
func (*assocTestDispatcher) Start() error      { return nil }
func (*assocTestDispatcher) Close() error      { return nil }

// Dispatch returns the same link every time: one association is one ray in
// transport/internet/udp.Dispatcher.
func (d *assocTestDispatcher) Dispatch(_ context.Context, dest net.Destination) (*transport.Link, error) {
	select {
	case d.dispatched <- dest:
	default:
	}
	return d.link, nil
}

func (*assocTestDispatcher) DispatchLink(context.Context, net.Destination, *transport.Link) error {
	return goerrors.New("DispatchLink is not used by the UDP relay")
}

// assocTestEnv is one UDP ASSOCIATE session: a control TCP connection through a
// real loopback socket pair, a client UDP socket, and the relay socket address
// the server returned in the ASSOCIATE reply.
type assocTestEnv struct {
	t          *testing.T
	dispatcher *assocTestDispatcher

	clientTCP gonet.Conn
	clientUDP gonet.PacketConn
	relay     *gonet.UDPAddr

	processResult   chan error
	processReturned bool
	processErr      error
}

// TestUDPAssociateIsAliveWhileControlTCPIsOpen checks that the association
// relays datagrams in both directions while the control TCP connection is open
// and ends as soon as that connection is closed.
func TestUDPAssociateIsAliveWhileControlTCPIsOpen(t *testing.T) {
	env := startUDPAssociate(t)
	defer env.close()

	dest := net.UDPDestination(net.LocalHostIP, net.Port(5353))

	// Two round trips: the relay carries the datagram to the outbound, carries
	// the answer back, and keeps working for the next query.
	env.relayRoundTrip(t, dest, []byte("query-1"), []byte("answer-1"), true)
	env.requireProcessRunning(t)
	env.relayRoundTrip(t, dest, []byte("query-2"), []byte("answer-2"), false)
	env.requireProcessRunning(t)

	// Closing the control TCP connection ends the association: Process returns
	// and the per-association relay socket is closed.
	if err := env.clientTCP.Close(); err != nil {
		t.Fatalf("failed to close the control TCP connection: %v", err)
	}
	env.waitProcess(t, "after the control TCP connection was closed")
	env.assertRelaySocketReleased(t)
}

// TestUDPAssociateEndsWhenOutboundLinkEnds checks that an outbound ending its
// link closes the association, the way transport/internet/udp.Dispatcher does
// when a DNS-like outbound hits LinkIdleTimeout (connEntry.terminate interrupts
// both ends of the link).
func TestUDPAssociateEndsWhenOutboundLinkEnds(t *testing.T) {
	env := startUDPAssociate(t)
	defer env.close()

	dest := net.UDPDestination(net.LocalHostIP, net.Port(5353))
	env.relayRoundTrip(t, dest, []byte("query-1"), []byte("answer-1"), true)
	env.requireProcessRunning(t)

	common.Interrupt(env.dispatcher.link.Reader)
	common.Interrupt(env.dispatcher.link.Writer)

	// The association must end: the server closes the control TCP connection and
	// Process returns.
	if err := env.clientTCP.SetReadDeadline(time.Now().Add(assocTestWait)); err != nil {
		t.Fatalf("failed to set a deadline on the control TCP connection: %v", err)
	}
	var probe [1]byte
	if _, err := env.clientTCP.Read(probe[:]); err == nil {
		t.Fatal("control TCP connection is still open after the outbound link ended")
	}
	env.waitProcess(t, "after the outbound link ended")
	env.assertRelaySocketReleased(t)
}

// startUDPAssociate runs Server.Process on a loopback TCP connection and performs
// the SOCKS5 UDP ASSOCIATE handshake, returning the ready association.
func startUDPAssociate(t *testing.T) *assocTestEnv {
	t.Helper()

	listener, err := gonet.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on loopback: %v", err)
	}
	defer listener.Close()

	type acceptResult struct {
		conn gonet.Conn
		err  error
	}
	accepted := make(chan acceptResult, 1)
	go func() {
		conn, err := listener.Accept()
		accepted <- acceptResult{conn: conn, err: err}
	}()

	clientTCP, err := gonet.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("failed to dial loopback: %v", err)
	}

	var serverConn gonet.Conn
	select {
	case res := <-accepted:
		if res.err != nil {
			clientTCP.Close()
			t.Fatalf("failed to accept loopback connection: %v", res.err)
		}
		serverConn = res.conn
	case <-time.After(assocTestWait):
		clientTCP.Close()
		t.Fatalf("loopback connection was not accepted within %v", assocTestWait)
	}

	instance, err := core.New(&core.Config{})
	if err != nil {
		t.Fatalf("failed to create xray instance: %v", err)
	}
	t.Cleanup(func() { instance.Close() })

	ctx := context.WithValue(context.Background(), core.XrayKey(1), instance)
	// Server.NewServer reads the cone flag with this plain string key, the same
	// way core.New stores it for the instance context.
	const coneContextKey = "cone"
	ctx = context.WithValue(ctx, coneContextKey, false)
	ctx = session.ContextWithInbound(ctx, &session.Inbound{
		Source:  net.DestinationFromAddr(clientTCP.LocalAddr()),
		Local:   net.DestinationFromAddr(serverConn.LocalAddr()),
		Gateway: net.TCPDestination(net.LocalHostIP, net.Port(1080)),
	})

	server, err := NewServer(ctx, &ServerConfig{UdpEnabled: true})
	if err != nil {
		t.Fatalf("failed to create socks server: %v", err)
	}

	dispatcher := newAssocTestDispatcher()
	env := &assocTestEnv{
		t:             t,
		dispatcher:    dispatcher,
		clientTCP:     clientTCP,
		processResult: make(chan error, 1),
	}
	go func() {
		env.processResult <- server.Process(ctx, net.Network_TCP, serverConn, dispatcher)
	}()

	if err := clientTCP.SetDeadline(time.Now().Add(assocTestWait)); err != nil {
		t.Fatalf("failed to set a deadline on the control TCP connection: %v", err)
	}
	socks5Greet(t, clientTCP)
	env.relay = socks5UDPAssociate(t, clientTCP)
	if err := clientTCP.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("failed to clear the deadline on the control TCP connection: %v", err)
	}

	clientUDP, err := gonet.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to open a loopback UDP socket: %v", err)
	}
	env.clientUDP = clientUDP

	return env
}

// socks5Greet performs the method negotiation of a SOCKS5 connection without
// authentication.
func socks5Greet(t *testing.T, conn gonet.Conn) {
	t.Helper()

	if _, err := conn.Write([]byte{socks5Version, 1 /* methods */, authNotRequired}); err != nil {
		t.Fatalf("failed to send the SOCKS5 greeting: %v", err)
	}
	var reply [2]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		t.Fatalf("failed to read the SOCKS5 greeting reply: %v", err)
	}
	if reply[0] != socks5Version || reply[1] != authNotRequired {
		t.Fatalf("unexpected SOCKS5 greeting reply: %v", reply)
	}
}

// socks5UDPAssociate sends the UDP ASSOCIATE request and returns the relay
// address the server answered with.
func socks5UDPAssociate(t *testing.T, conn gonet.Conn) *gonet.UDPAddr {
	t.Helper()

	// VER, CMD = UDP ASSOCIATE, RSV, ATYP = IPv4, DST.ADDR = 0.0.0.0, DST.PORT = 0:
	// the client does not know in advance which address it will send from.
	request := []byte{socks5Version, cmdUDPAssociate, 0x00, 0x01, 0, 0, 0, 0, 0, 0}
	if _, err := conn.Write(request); err != nil {
		t.Fatalf("failed to send the UDP ASSOCIATE request: %v", err)
	}

	var header [4]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		t.Fatalf("failed to read the UDP ASSOCIATE reply: %v", err)
	}
	if header[0] != socks5Version {
		t.Fatalf("unexpected version in the UDP ASSOCIATE reply: %d", header[0])
	}
	if header[1] != statusSuccess {
		t.Fatalf("UDP ASSOCIATE was rejected with status %d", header[1])
	}

	var ip gonet.IP
	switch header[3] {
	case 0x01:
		ip = make(gonet.IP, gonet.IPv4len)
	case 0x04:
		ip = make(gonet.IP, gonet.IPv6len)
	default:
		t.Fatalf("unsupported address type %d in the UDP ASSOCIATE reply", header[3])
	}
	if _, err := io.ReadFull(conn, ip); err != nil {
		t.Fatalf("failed to read the relay address: %v", err)
	}
	var portBytes [2]byte
	if _, err := io.ReadFull(conn, portBytes[:]); err != nil {
		t.Fatalf("failed to read the relay port: %v", err)
	}

	port := int(binary.BigEndian.Uint16(portBytes[:]))
	if port == 0 {
		t.Fatal("the relay port in the UDP ASSOCIATE reply is zero")
	}
	return &gonet.UDPAddr{IP: ip, Port: port}
}

// relayRoundTrip sends a SOCKS5 UDP datagram to the relay, checks that the
// outbound link receives it with the destination attached, answers on the link
// and checks the answer arrives back on the client's UDP socket.
func (e *assocTestEnv) relayRoundTrip(t *testing.T, dest net.Destination, query, answer []byte, answerWithSource bool) {
	t.Helper()

	// Client -> relay: SOCKS5 UDP request header followed by the payload.
	var datagram bytes.Buffer
	writer := &UDPWriter{
		Writer:  &datagram,
		Request: &protocol.RequestHeader{Address: dest.Address, Port: dest.Port},
	}
	queryBuffer := buf.New()
	common.Must2(queryBuffer.Write(query))
	if err := writer.WriteMultiBuffer(buf.MultiBuffer{queryBuffer}); err != nil {
		t.Fatalf("failed to encode a client UDP datagram: %v", err)
	}
	if _, err := e.clientUDP.WriteTo(datagram.Bytes(), e.relay); err != nil {
		t.Fatalf("failed to send a UDP datagram to the relay %v: %v", e.relay, err)
	}

	// Relay -> outbound: handleUDPPayload parses the header and passes the payload
	// to the dispatcher's link with its destination.
	mb, err := e.dispatcher.toOutbound.ReadMultiBufferTimeout(assocTestWait)
	if err != nil {
		t.Fatalf("the relay did not deliver the datagram to the outbound link: %v", err)
	}
	if len(mb) != 1 {
		buf.ReleaseMulti(mb)
		t.Fatalf("expected one buffer on the outbound link, got %d", len(mb))
	}
	deliveredDest := ""
	if mb[0].UDP != nil {
		deliveredDest = mb[0].UDP.String()
	}
	deliveredPayload := string(mb[0].Bytes())
	buf.ReleaseMulti(mb)
	if deliveredDest != dest.String() {
		t.Fatalf("the outbound link got destination %q, want %q", deliveredDest, dest.String())
	}
	if deliveredPayload != string(query) {
		t.Fatalf("the outbound link got payload %q, want %q", deliveredPayload, query)
	}

	// Outbound -> relay -> client.
	answerBuffer := buf.New()
	common.Must2(answerBuffer.Write(answer))
	if answerWithSource {
		// An outbound may attach the source of an answer; the relay then puts that
		// source into the SOCKS5 UDP response header.
		answerDest := dest
		answerBuffer.UDP = &answerDest
	}
	if err := e.dispatcher.fromOutbound.WriteMultiBuffer(buf.MultiBuffer{answerBuffer}); err != nil {
		t.Fatalf("failed to write the answer to the outbound link: %v", err)
	}

	if err := e.clientUDP.SetReadDeadline(time.Now().Add(assocTestWait)); err != nil {
		t.Fatalf("failed to set a deadline on the client UDP socket: %v", err)
	}
	raw := make([]byte, buf.Size)
	n, _, err := e.clientUDP.ReadFrom(raw)
	if err != nil {
		t.Fatalf("the relay did not send the answer back to the client: %v", err)
	}

	// UDPReader is the client-side counterpart of the relay: it strips the header
	// and annotates the buffer with the source address of the datagram.
	reply, err := (&UDPReader{Reader: bytes.NewReader(raw[:n])}).ReadMultiBuffer()
	if err != nil {
		t.Fatalf("failed to decode the UDP response of the relay: %v", err)
	}
	if len(reply) != 1 {
		buf.ReleaseMulti(reply)
		t.Fatalf("expected one UDP response, got %d", len(reply))
	}
	gotSource := ""
	if reply[0].UDP != nil {
		gotSource = reply[0].UDP.String()
	}
	gotAnswer := string(reply[0].Bytes())
	buf.ReleaseMulti(reply)
	if gotSource != dest.String() {
		t.Fatalf("the UDP response came from %q, want %q", gotSource, dest.String())
	}
	if gotAnswer != string(answer) {
		t.Fatalf("the UDP response payload is %q, want %q", gotAnswer, answer)
	}
}

// requireProcessRunning fails when Server.Process has already returned while the
// association is still expected to be alive.
func (e *assocTestEnv) requireProcessRunning(t *testing.T) {
	t.Helper()

	select {
	case e.processErr = <-e.processResult:
		e.processReturned = true
		t.Fatalf("Server.Process returned while the association was expected to be alive: %v", e.processErr)
	default:
	}
}

// waitProcess waits for Server.Process to return.
func (e *assocTestEnv) waitProcess(t *testing.T, when string) error {
	t.Helper()

	if e.processReturned {
		t.Fatalf("Server.Process was already reported as returned (%s)", when)
	}
	select {
	case e.processErr = <-e.processResult:
		e.processReturned = true
	case <-time.After(assocTestWait):
		t.Fatalf("Server.Process did not return within %v %s", assocTestWait, when)
	}
	t.Logf("Server.Process returned %v %s", e.processErr, when)
	return e.processErr
}

// assertRelaySocketReleased checks that the per-association UDP socket is gone:
// while it is open the relay port cannot be bound by anyone else. The kernel may
// keep the port of a just-closed socket visible for a moment (sockets with
// SO_REUSEPORT are unhashed under RCU), so the bind is retried up to the deadline.
func (e *assocTestEnv) assertRelaySocketReleased(t *testing.T) {
	t.Helper()

	deadline := time.Now().Add(assocTestWait)
	for attempt := 0; ; attempt++ {
		conn, err := gonet.ListenPacket("udp", e.relay.String())
		if err == nil {
			conn.Close()
			if attempt > 0 {
				t.Logf("the relay port %v became free after %d retries", e.relay, attempt)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the relay socket %v is still bound after the association ended: %v", e.relay, err)
		}
		<-time.After(5 * time.Millisecond)
	}
}

func (e *assocTestEnv) close() {
	if e.clientUDP != nil {
		e.clientUDP.Close()
	}
	if e.clientTCP != nil {
		e.clientTCP.Close()
	}
	if e.processReturned {
		return
	}
	select {
	case e.processErr = <-e.processResult:
		e.processReturned = true
	case <-time.After(assocTestWait):
		e.t.Errorf("Server.Process did not return after the association was closed")
	}
}
