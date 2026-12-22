package server

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/boozec/rabbit/internal/protocol"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap/zaptest"
)

// What a runner got back from the worker
type response struct {
	stdout bytes.Buffer
	stderr bytes.Buffer
	exit   int32
	errMsg string
}

// Start a server that is stopped at the end of the test
func startServer(t *testing.T, setup func(*Server)) string {
	s := NewServer("127.0.0.1:0")
	s.Logger = zaptest.NewLogger(t)
	if setup != nil {
		setup(s)
	}

	go s.Start()
	t.Cleanup(func() { s.Stop() })

	return waitForServer(t, s)
}

// Send a request and read the frames until the last one
func sendRequest(t *testing.T, addr string, req protocol.Request) response {
	var res response

	conn, err := net.Dial("tcp", addr)
	if !assert.NoError(t, err) {
		return res
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(10 * time.Second))

	if !assert.NoError(t, protocol.WriteRequest(conn, req)) {
		return res
	}

	for {
		typ, payload, err := protocol.ReadFrame(conn)
		if !assert.NoError(t, err) {
			return res
		}

		switch typ {
		case protocol.FrameStdout:
			res.stdout.Write(payload)
		case protocol.FrameStderr:
			res.stderr.Write(payload)
		case protocol.FrameExit:
			res.exit, _ = protocol.ExitCode(payload)
			return res
		case protocol.FrameError:
			res.errMsg = string(payload)
			return res
		}
	}
}

// TestExec_Output tests if the output of a command is sent back, and if a
// command without output ends right away.
func TestExec_Output(t *testing.T) {
	addr := startServer(t, nil)

	res := sendRequest(t, addr, protocol.Request{Args: []string{"echo", "hello  world"}})
	assert.Equal(t, "hello  world\n", res.stdout.String())
	assert.Equal(t, int32(0), res.exit)

	start := time.Now()
	res = sendRequest(t, addr, protocol.Request{Args: []string{"true"}})
	assert.Equal(t, int32(0), res.exit)
	assert.Less(t, time.Since(start), 2*time.Second)
}

// TestExec_LargeOutput tests if an output bigger than a frame is not truncated.
func TestExec_LargeOutput(t *testing.T) {
	addr := startServer(t, nil)

	res := sendRequest(t, addr, protocol.Request{Args: []string{"sh", "-c", "head -c 1048576 /dev/zero"}})
	assert.Equal(t, 1<<20, res.stdout.Len())
	assert.Equal(t, int32(0), res.exit)
}

// TestExec_Failure tests if a failing command keeps its output and exit code.
func TestExec_Failure(t *testing.T) {
	addr := startServer(t, nil)

	res := sendRequest(t, addr, protocol.Request{Args: []string{"sh", "-c", "echo out; echo err >&2; exit 3"}})
	assert.Equal(t, "out\n", res.stdout.String())
	assert.Equal(t, "err\n", res.stderr.String())
	assert.Equal(t, int32(3), res.exit)
}

// TestExec_Errors tests if a missing binary and an empty command are errors.
func TestExec_Errors(t *testing.T) {
	addr := startServer(t, nil)

	res := sendRequest(t, addr, protocol.Request{Args: []string{"/no/such/binary"}})
	assert.NotEmpty(t, res.errMsg)

	res = sendRequest(t, addr, protocol.Request{})
	assert.Equal(t, "empty command", res.errMsg)
}

// TestExec_Token tests if a request needs the worker token.
func TestExec_Token(t *testing.T) {
	addr := startServer(t, func(s *Server) { s.Token = "secret" })

	res := sendRequest(t, addr, protocol.Request{Args: []string{"true"}, Token: "wrong"})
	assert.Equal(t, "unauthorized", res.errMsg)

	res = sendRequest(t, addr, protocol.Request{Args: []string{"true"}, Token: "secret"})
	assert.Empty(t, res.errMsg)
	assert.Equal(t, int32(0), res.exit)
}

// TestExec_MaxRuntime tests if a command is killed when it runs too long.
func TestExec_MaxRuntime(t *testing.T) {
	addr := startServer(t, func(s *Server) { s.MaxRuntime = 300 * time.Millisecond })

	start := time.Now()
	res := sendRequest(t, addr, protocol.Request{Args: []string{"sleep", "30"}})
	assert.Contains(t, res.errMsg, "timed out")
	assert.Less(t, time.Since(start), 5*time.Second)
}

// TestExec_Disconnect tests if a command is killed when the runner goes away.
func TestExec_Disconnect(t *testing.T) {
	addr := startServer(t, nil)
	marker := filepath.Join(t.TempDir(), "done")

	conn, err := net.Dial("tcp", addr)
	if !assert.NoError(t, err) {
		return
	}
	protocol.WriteRequest(conn, protocol.Request{Args: []string{"sh", "-c", "sleep 1; touch " + marker}})

	time.Sleep(200 * time.Millisecond)
	conn.Close()
	time.Sleep(1500 * time.Millisecond)

	_, err = os.Stat(marker)
	assert.Error(t, err, "process survived the runner disconnection")
}
