package server

import (
	"bufio"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"sync"
	"time"

	"github.com/boozec/rabbit/internal/protocol"
)

const (
	requestTimeout = 10 * time.Second // time the runner has to send its request
	writeTimeout   = 30 * time.Second // time the runner has to consume each frame
)

// Serialize the frames written by the stdout and stderr copiers
type frameConn struct {
	mu   sync.Mutex
	conn net.Conn
}

func (f *frameConn) write(typ byte, p []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return protocol.WriteFrame(f.conn, typ, p)
}

type streamWriter struct {
	fc     *frameConn
	typ    byte
	cancel context.CancelFunc
}

func (w *streamWriter) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		n := min(len(p), protocol.ChunkSize)
		if err := w.fc.write(w.typ, p[:n]); err != nil {
			w.cancel() // runner is gone or stalled: stop the process
			return total, err
		}
		total += n
		p = p[n:]
	}
	return total, nil
}

// Read one request from the connection, run it and stream the result back
func (s *Server) serveExec(ctx context.Context, conn net.Conn) error {
	reader := bufio.NewReader(conn)

	conn.SetReadDeadline(time.Now().Add(requestTimeout))
	req, err := protocol.ReadRequest(reader)
	conn.SetReadDeadline(time.Time{})
	if err != nil {
		return fmt.Errorf("failed to read request: %w", err)
	}

	fc := &frameConn{conn: conn}
	fail := func(msg string) error {
		fc.write(protocol.FrameError, []byte(msg))
		return errors.New(msg)
	}

	if s.Token != "" && subtle.ConstantTimeCompare([]byte(req.Token), []byte(s.Token)) != 1 {
		return fail("unauthorized")
	}
	if len(req.Args) == 0 || req.Args[0] == "" {
		return fail("empty command")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if s.MaxRuntime > 0 {
		var c2 context.CancelFunc
		ctx, c2 = context.WithTimeout(ctx, s.MaxRuntime)
		defer c2()
	}

	// The runner sends nothing after the request, so any read result means
	// it disconnected: kill the process.
	go func() {
		io.Copy(io.Discard, reader)
		cancel()
	}()

	cmd := exec.CommandContext(ctx, req.Args[0], req.Args[1:]...)
	cmd.Stdout = &streamWriter{fc, protocol.FrameStdout, cancel}
	cmd.Stderr = &streamWriter{fc, protocol.FrameStderr, cancel}
	cmd.WaitDelay = 2 * time.Second
	setupProcess(cmd)

	s.Logger.Sugar().Infof("executing %q", req.Args)
	err = cmd.Run()

	var ee *exec.ExitError
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return fail(fmt.Sprintf("command timed out after %s", s.MaxRuntime))
	case ctx.Err() != nil:
		return fmt.Errorf("command %q cancelled", req.Args[0])
	case errors.As(err, &ee):
		return protocol.WriteExit(connWriter{fc}, exitCode(ee.ProcessState))
	case err != nil:
		return fail(err.Error()) // e.g. executable not found
	}
	return protocol.WriteExit(connWriter{fc}, 0)
}

// Write already-framed data on a `frameConn`
type connWriter struct{ fc *frameConn }

func (c connWriter) Write(p []byte) (int, error) {
	c.fc.mu.Lock()
	defer c.fc.mu.Unlock()
	c.fc.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return c.fc.conn.Write(p)
}
