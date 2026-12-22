package server

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap/zaptest"
)

// Wait for the server to actually start listening
func waitForServer(t *testing.T, s *Server) string {
	for i := 0; i < 50; i++ {
		if addr := s.Addr(); addr != "" {
			return addr
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("server failed to start listener")
	return ""
}

// TestNewServer tests if a new server initializes its connections map.
func TestNewServer(t *testing.T) {
	server := NewServer("127.0.0.1:0")

	server.Lock()
	defer server.Unlock()
	assert.NotNil(t, server.connections)
}

// TestServerStartAndStop tests if the server stops when asked to.
func TestServerStartAndStop(t *testing.T) {
	server := NewServer("127.0.0.1:0")
	server.Logger = zaptest.NewLogger(t)

	errChan := make(chan error, 1)
	go func() {
		errChan <- server.Start()
	}()

	waitForServer(t, server)
	server.Stop()

	select {
	case err := <-errChan:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("server did not stop in time")
	}
}

// TestServerHandleConnection tests if the handshake and serve functions are
// called for a new connection.
func TestServerHandleConnection(t *testing.T) {
	server := NewServer("127.0.0.1:0")
	server.Logger = zaptest.NewLogger(t)

	handshakeDone := make(chan struct{})
	server.HandshakeFn = func(conn net.Conn) error {
		close(handshakeDone)
		return nil
	}

	msgReceived := make(chan []byte, 1)
	server.ServeFn = func(ctx context.Context, conn net.Conn) error {
		buf := make([]byte, 64)
		n, err := conn.Read(buf)
		if n > 0 {
			msgReceived <- buf[:n]
		}
		return err
	}

	go server.Start()
	addr := waitForServer(t, server)

	clientConn, err := net.Dial("tcp", addr)
	assert.NoError(t, err)
	defer clientConn.Close()

	<-handshakeDone

	clientConn.Write([]byte("hello\n"))

	select {
	case msg := <-msgReceived:
		assert.Equal(t, "hello\n", string(msg))
	case <-time.After(time.Second):
		t.Error("timeout waiting for message")
	}

	server.Stop()
}

// TestServerMultipleConnections tests if every connection is removed once the
// clients close it.
func TestServerMultipleConnections(t *testing.T) {
	server := NewServer("127.0.0.1:0")
	server.Logger = zaptest.NewLogger(t)

	go server.Start()
	addr := waitForServer(t, server)

	numClients := 10
	var wg sync.WaitGroup
	wg.Add(numClients)

	for i := 0; i < numClients; i++ {
		go func(id int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				return
			}
			fmt.Fprintf(conn, "data %d\n", id)
			time.Sleep(20 * time.Millisecond)
			conn.Close()
		}(i)
	}

	wg.Wait()

	// Let the server's `removeConnection` defer catch up
	time.Sleep(50 * time.Millisecond)

	server.Stop()

	server.Lock()
	defer server.Unlock()
	assert.Empty(t, server.connections)
}
