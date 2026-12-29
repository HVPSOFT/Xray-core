package splithttp

import (
	"errors"
	"io"
	"net"
	"time"
)

type splitConn struct {
	writer     io.WriteCloser
	reader     io.ReadCloser
	remoteAddr net.Addr
	localAddr  net.Addr
	onClose    func()
}

func (c *splitConn) Write(b []byte) (int, error) {
	return c.writer.Write(b)
}

func (c *splitConn) Read(b []byte) (int, error) {
	return c.reader.Read(b)
}

func (c *splitConn) Close() error {
	if c.onClose != nil {
		c.onClose()
	}

	// a dial that failed part-way leaves one side unset, and Close is what releases the
	// side that did come up. Both sides are always released, whatever the first one returns,
	// and neither error is dropped: the reader's comes first, so a reader failure is never
	// hidden behind the writer's (upstream returned the writer's, which is nil when only the
	// reader failed) and a writer failure is not lost either.
	var writerErr, readerErr error
	if c.writer != nil {
		writerErr = c.writer.Close()
	}
	if c.reader != nil {
		readerErr = c.reader.Close()
	}
	return errors.Join(readerErr, writerErr)
}

func (c *splitConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *splitConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *splitConn) SetDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}

func (c *splitConn) SetReadDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}

func (c *splitConn) SetWriteDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}
