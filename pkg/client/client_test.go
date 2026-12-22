package client_test

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"github.com/boozec/rabbit/internal/server"
	"github.com/boozec/rabbit/pkg/client"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

// Start a worker that is stopped at the end of the test
func startWorker(t *testing.T) string {
	s := server.NewServer("127.0.0.1:0")
	s.Logger = zap.NewNop()

	go s.Start()
	t.Cleanup(func() { s.Stop() })

	for i := 0; i < 100; i++ {
		if addr := s.Addr(); addr != "" {
			return addr
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("worker did not start")
	return ""
}

// TestExec tests if a command is executed and its output and exit code are returned.
func TestExec(t *testing.T) {
	c, err := client.New(startWorker(t))
	if !assert.NoError(t, err) {
		return
	}
	defer c.Close()

	var stdout, stderr bytes.Buffer
	code, err := c.Exec(context.Background(), []string{"sh", "-c", "echo out; echo err >&2; exit 2"}, &stdout, &stderr)
	assert.NoError(t, err)
	assert.Equal(t, 2, code)
	assert.Equal(t, "out\n", stdout.String())
	assert.Equal(t, "err\n", stderr.String())
}

// TestConnect_Unavailable tests if a worker that is not listening is reported
// as unavailable, so another one can be used.
func TestConnect_Unavailable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	addr := ln.Addr().String()
	ln.Close()

	c, err := client.New(addr, client.WithIdleTimeout(2*time.Second))
	if !assert.NoError(t, err) {
		return
	}
	defer c.Close()

	assert.ErrorIs(t, c.Connect(context.Background()), client.ErrUnavailable)

	code, err := c.Exec(context.Background(), []string{"true"}, &bytes.Buffer{}, &bytes.Buffer{})
	assert.ErrorIs(t, err, client.ErrUnavailable)
	assert.Equal(t, -1, code)
}

// TestExec_IdleTimeout tests if a silent worker is given up after the idle
// timeout, and if output keeps resetting it.
func TestExec_IdleTimeout(t *testing.T) {
	c, err := client.New(startWorker(t), client.WithIdleTimeout(500*time.Millisecond))
	if !assert.NoError(t, err) {
		return
	}
	defer c.Close()

	start := time.Now()
	_, err = c.Exec(context.Background(), []string{"sleep", "10"}, &bytes.Buffer{}, &bytes.Buffer{})
	assert.ErrorIs(t, err, client.ErrIdleTimeout)
	assert.Less(t, time.Since(start), 3*time.Second)

	// Three seconds in total, but never silent for more than 0.4 seconds
	var stdout bytes.Buffer
	code, err := c.Exec(context.Background(), []string{"sh", "-c", "for i in 1 2 3 4 5 6 7; do echo $i; sleep 0.4; done"}, &stdout, &bytes.Buffer{})
	assert.NoError(t, err)
	assert.Equal(t, 0, code)
	assert.Equal(t, "1\n2\n3\n4\n5\n6\n7\n", stdout.String())
}
