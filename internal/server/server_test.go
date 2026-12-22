package server

import (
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

// TestNewServer tests if a new server has a logger, a default max runtime and
// a default max jobs.
func TestNewServer(t *testing.T) {
	server := NewServer("127.0.0.1:0")

	assert.NotNil(t, server.Logger)
	assert.Equal(t, 5*time.Minute, server.MaxRuntime)
	assert.Equal(t, 10, server.MaxJobs)
	assert.Empty(t, server.Addr())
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
	assert.NoError(t, server.Stop())

	select {
	case err := <-errChan:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("server did not stop in time")
	}
}

// TestServerStart_AddressInUse tests if starting on a used address fails.
func TestServerStart_AddressInUse(t *testing.T) {
	first := NewServer("127.0.0.1:0")
	first.Logger = zaptest.NewLogger(t)
	go first.Start()
	defer first.Stop()
	addr := waitForServer(t, first)

	second := NewServer(addr)
	second.Logger = zaptest.NewLogger(t)
	assert.Error(t, second.Start())
}
