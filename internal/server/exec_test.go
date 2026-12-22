package server

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/boozec/rabbit/pkg/client"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// What a runner got back from the worker
type response struct {
	stdout bytes.Buffer
	stderr bytes.Buffer
	exit   int
	err    error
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

// Run a command on the worker with a client
func run(t *testing.T, addr string, token string, args ...string) response {
	var res response

	c, err := client.New(addr, client.WithToken(token))
	if !assert.NoError(t, err) {
		return res
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	res.exit, res.err = c.Exec(ctx, args, &res.stdout, &res.stderr)
	return res
}

// TestExec_Output tests if the output of a command is sent back, and if a
// command without output ends right away.
func TestExec_Output(t *testing.T) {
	addr := startServer(t, nil)

	res := run(t, addr, "", "echo", "hello  world")
	assert.NoError(t, res.err)
	assert.Equal(t, "hello  world\n", res.stdout.String())
	assert.Equal(t, 0, res.exit)

	start := time.Now()
	res = run(t, addr, "", "true")
	assert.NoError(t, res.err)
	assert.Equal(t, 0, res.exit)
	assert.Less(t, time.Since(start), 2*time.Second)
}

// TestExec_LargeOutput tests if an output bigger than a message is not truncated.
func TestExec_LargeOutput(t *testing.T) {
	addr := startServer(t, nil)

	res := run(t, addr, "", "sh", "-c", "head -c 1048576 /dev/zero")
	assert.NoError(t, res.err)
	assert.Equal(t, 1<<20, res.stdout.Len())
	assert.Equal(t, 0, res.exit)
}

// TestExec_Failure tests if a failing command keeps its output and exit code.
func TestExec_Failure(t *testing.T) {
	addr := startServer(t, nil)

	res := run(t, addr, "", "sh", "-c", "echo out; echo err >&2; exit 3")
	assert.NoError(t, res.err)
	assert.Equal(t, "out\n", res.stdout.String())
	assert.Equal(t, "err\n", res.stderr.String())
	assert.Equal(t, 3, res.exit)
}

// TestExec_Signal tests if a command killed by a signal reports 128 + signal.
func TestExec_Signal(t *testing.T) {
	addr := startServer(t, nil)

	res := run(t, addr, "", "sh", "-c", "kill -9 $$")
	assert.NoError(t, res.err)
	assert.Equal(t, 137, res.exit)
}

// TestExec_Errors tests if a missing binary and an empty command are errors.
func TestExec_Errors(t *testing.T) {
	addr := startServer(t, nil)

	res := run(t, addr, "", "/no/such/binary")
	assert.Equal(t, codes.FailedPrecondition, status.Code(res.err))

	res = run(t, addr, "")
	assert.Equal(t, codes.InvalidArgument, status.Code(res.err))
}

// TestExec_TokenOnWorkerWithoutToken tests if a call with a token is refused by
// a worker that has none.
func TestExec_TokenOnWorkerWithoutToken(t *testing.T) {
	addr := startServer(t, nil)

	res := run(t, addr, "secret", "true")
	assert.Equal(t, codes.Unauthenticated, status.Code(res.err))
	assert.Contains(t, status.Convert(res.err).Message(), "no token")

	res = run(t, addr, "", "true")
	assert.NoError(t, res.err)
}

// TestExec_Token tests if a call needs the worker token.
func TestExec_Token(t *testing.T) {
	addr := startServer(t, func(s *Server) { s.Token = "secret" })

	res := run(t, addr, "wrong", "true")
	assert.Equal(t, codes.Unauthenticated, status.Code(res.err))

	res = run(t, addr, "", "true")
	assert.Equal(t, codes.Unauthenticated, status.Code(res.err))

	res = run(t, addr, "secret", "true")
	assert.NoError(t, res.err)
	assert.Equal(t, 0, res.exit)
}

// TestExec_MaxRuntime tests if a command is killed when it runs too long.
func TestExec_MaxRuntime(t *testing.T) {
	addr := startServer(t, func(s *Server) { s.MaxRuntime = 300 * time.Millisecond })

	start := time.Now()
	res := run(t, addr, "", "sleep", "30")
	assert.Equal(t, codes.DeadlineExceeded, status.Code(res.err))
	assert.Less(t, time.Since(start), 5*time.Second)
}

// TestExec_Cancel tests if a command is killed when the runner cancels the call.
func TestExec_Cancel(t *testing.T) {
	addr := startServer(t, nil)
	marker := filepath.Join(t.TempDir(), "done")

	c, err := client.New(addr)
	if !assert.NoError(t, err) {
		return
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	_, err = c.Exec(ctx, []string{"sh", "-c", "sleep 1; touch " + marker}, &bytes.Buffer{}, &bytes.Buffer{})
	assert.Error(t, err)

	time.Sleep(1500 * time.Millisecond)
	_, err = os.Stat(marker)
	assert.Error(t, err, "process survived the cancellation")
}

// TestExec_Stop tests if the commands still running are killed when the server stops.
func TestExec_Stop(t *testing.T) {
	s := NewServer("127.0.0.1:0")
	s.Logger = zaptest.NewLogger(t)
	go s.Start()
	addr := waitForServer(t, s)
	marker := filepath.Join(t.TempDir(), "done")

	go func() {
		time.Sleep(300 * time.Millisecond)
		s.Stop()
	}()

	res := run(t, addr, "", "sh", "-c", "sleep 1; touch "+marker)
	assert.Error(t, res.err)

	time.Sleep(1500 * time.Millisecond)
	_, err := os.Stat(marker)
	assert.Error(t, err, "process survived the server stop")
}
