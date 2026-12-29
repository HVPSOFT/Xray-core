package splithttp

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
)

type countingCloser struct {
	closes int
	err    error
}

func (c *countingCloser) Read(p []byte) (int, error)  { return 0, io.EOF }
func (c *countingCloser) Write(p []byte) (int, error) { return len(p), nil }
func (c *countingCloser) Close() error {
	c.closes++
	return c.err
}

// A dial that fails after Dialer.AddRunning leaves one side of splitConn unset, and the error path
// closes the connection anyway: Close must release the side that did come up instead of panicking.
func TestSplitConnCloseHandlesAnUnsetSide(t *testing.T) {
	reader := &countingCloser{}
	onClose := 0
	conn := splitConn{reader: reader, onClose: func() { onClose++ }}
	if err := conn.Close(); err != nil {
		t.Fatalf("Close with only a reader: %v", err)
	}
	if reader.closes != 1 {
		t.Errorf("reader closed %d times, want 1", reader.closes)
	}
	if onClose != 1 {
		t.Errorf("onClose called %d times, want 1", onClose)
	}

	writer := &countingCloser{}
	conn = splitConn{writer: writer}
	if err := conn.Close(); err != nil {
		t.Fatalf("Close with only a writer: %v", err)
	}
	if writer.closes != 1 {
		t.Errorf("writer closed %d times, want 1", writer.closes)
	}

	conn = splitConn{}
	if err := conn.Close(); err != nil {
		t.Fatalf("Close with no sides: %v", err)
	}
}

func TestSplitConnCloseReportsTheReaderError(t *testing.T) {
	writerErr := errors.New("writer")
	readerErr := errors.New("reader")

	// writer closed cleanly, reader failed: the reader error comes back (upstream returned the
	// writer's error here, which is nil, so the failure disappeared)
	conn := splitConn{writer: &countingCloser{}, reader: &countingCloser{err: readerErr}}
	if err := conn.Close(); !errors.Is(err, readerErr) {
		t.Errorf("Close returned %v, want the reader error", err)
	}

	// both failed: the reader's error is what is reported, and the writer's is kept as well
	conn = splitConn{writer: &countingCloser{err: writerErr}, reader: &countingCloser{err: readerErr}}
	err := conn.Close()
	if !errors.Is(err, readerErr) {
		t.Errorf("Close returned %v, want the reader error", err)
	}
	if !errors.Is(err, writerErr) {
		t.Errorf("Close returned %v, want the writer error kept too", err)
	}

	// only the writer failed
	conn = splitConn{writer: &countingCloser{err: writerErr}, reader: &countingCloser{}}
	if err := conn.Close(); !errors.Is(err, writerErr) {
		t.Errorf("Close returned %v, want the writer error", err)
	}
}

// splitConn is used as a net.Conn, whose Close may be called from several goroutines at once.
func TestSplitConnCloseIsSafeForConcurrentCallers(t *testing.T) {
	downloadReader, downloadWriter := io.Pipe()
	uploadReader, uploadWriter := io.Pipe()
	defer downloadWriter.Close()
	defer uploadReader.Close()

	var onClose atomic.Int32
	conn := splitConn{
		writer:  uploadWriter,
		reader:  downloadReader,
		onClose: func() { onClose.Add(1) },
	}

	const callers = 4
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			_ = conn.Close()
		}()
	}
	wg.Wait()

	if got := onClose.Load(); got != callers {
		t.Errorf("onClose called %d times for %d concurrent Close calls, want %d", got, callers, callers)
	}
}

type closeCountingXmuxConn struct {
	closed int
}

func (c *closeCountingXmuxConn) IsClosed() bool { return false }
func (c *closeCountingXmuxConn) Close() error {
	c.closed++
	return nil
}

// A client retired by the manager is closed once its last session ends (DoneRunning -> maybeClose),
// and never while one is still running on it. A leak of AddRunning without its DoneRunning is what
// keeps a retired client — and its connections — alive for good.
func TestMaybeCloseRetiresAClientOnlyWhenIdle(t *testing.T) {
	xmuxConn := &closeCountingXmuxConn{}
	client := &XmuxClient{XmuxConn: xmuxConn}

	client.AddRunning()
	client.AddRunning()
	client.NotUsed.Store(true)
	client.DoneRunning()
	if xmuxConn.closed != 0 {
		t.Fatal("retired client closed while a session was still running on it")
	}
	client.DoneRunning()
	if xmuxConn.closed != 1 {
		t.Fatalf("retired client closed %d times after its last session ended, want 1", xmuxConn.closed)
	}

	live := &closeCountingXmuxConn{}
	liveClient := &XmuxClient{XmuxConn: live}
	liveClient.AddRunning()
	liveClient.DoneRunning()
	if live.closed != 0 {
		t.Errorf("client still in use was closed %d times, want 0", live.closed)
	}
}
