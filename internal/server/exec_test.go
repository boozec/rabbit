package server

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/boozec/rabbit/pkg/client"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"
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

// TestExec_MaxJobs tests if no more than `MaxJobs` commands run at the same
// time, and if the others start as soon as a slot is free.
func TestExec_MaxJobs(t *testing.T) {
	addr := startServer(t, func(s *Server) { s.MaxJobs = 2 })
	dir := t.TempDir()

	// Each job records when it starts and ends, and takes 700 milliseconds
	script := "date +%s.%N > " + dir + "/$0.start; sleep 0.7; date +%s.%N > " + dir + "/$0.end"

	var wg sync.WaitGroup
	for _, name := range []string{"a", "b", "c", "d"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := run(t, addr, "", "sh", "-c", script, name)
			assert.NoError(t, res.err)
		}()
	}
	wg.Wait()

	readTime := func(name string) float64 {
		data, err := os.ReadFile(filepath.Join(dir, name))
		assert.NoError(t, err)
		v, err := strconv.ParseFloat(strings.TrimSpace(string(data)), 64)
		assert.NoError(t, err)
		return v
	}

	// At every start, count the jobs already started and not ended yet
	for _, a := range []string{"a", "b", "c", "d"} {
		running := 0
		for _, b := range []string{"a", "b", "c", "d"} {
			if readTime(b+".start") <= readTime(a+".start") && readTime(b+".end") > readTime(a+".start") {
				running++
			}
		}
		assert.LessOrEqual(t, running, 2, "job %s started with %d jobs running", a, running)
	}
}

// TestExec_MaxJobsCancelWhileWaiting tests if a call cancelled while it waits
// for a slot never runs.
func TestExec_MaxJobsCancelWhileWaiting(t *testing.T) {
	addr := startServer(t, func(s *Server) { s.MaxJobs = 1 })
	marker := filepath.Join(t.TempDir(), "ran")

	// Take the only slot
	go run(t, addr, "", "sleep", "1.5")
	time.Sleep(300 * time.Millisecond)

	c, err := client.New(addr)
	if !assert.NoError(t, err) {
		return
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	_, err = c.Exec(ctx, []string{"touch", marker}, &bytes.Buffer{}, &bytes.Buffer{})
	assert.Error(t, err)

	// Once the slot is free, the cancelled command must not start
	time.Sleep(1800 * time.Millisecond)
	_, err = os.Stat(marker)
	assert.Error(t, err, "a cancelled command ran")
}

// TestExec_NoMaxJobs tests if every command runs at once without a limit.
func TestExec_NoMaxJobs(t *testing.T) {
	addr := startServer(t, func(s *Server) { s.MaxJobs = 0 })

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run(t, addr, "", "sleep", "0.5")
		}()
	}
	wg.Wait()

	assert.Less(t, time.Since(start), 1500*time.Millisecond)
}

// TestExec_LogDuration tests if the log tells how long a command took.
func TestExec_LogDuration(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	addr := startServer(t, func(s *Server) { s.Logger = zap.New(core) })

	res := run(t, addr, "", "sh", "-c", "sleep 0.3; exit 2")
	assert.NoError(t, res.err)

	var found bool
	for _, entry := range logs.All() {
		if strings.Contains(entry.Message, "exited with code 2 after ") {
			found = true
			assert.Regexp(t, `after (3\d\d|4\d\d)ms`, entry.Message)
		}
	}
	assert.True(t, found, "no log with the duration")
}

// TestExec_LogWait tests if the log tells how long a command waited for a
// slot, and only for the commands that had to wait.
func TestExec_LogWait(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	addr := startServer(t, func(s *Server) {
		s.Logger = zap.New(core)
		s.MaxJobs = 1
	})

	// The first one takes the slot for 0.6 seconds, the second waits for it
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		run(t, addr, "", "sh", "-c", "sleep 0.6; echo first")
	}()
	time.Sleep(200 * time.Millisecond)
	run(t, addr, "", "echo", "second")
	wg.Wait()

	var gotSlot, secondExit, firstExit string
	for _, entry := range logs.All() {
		switch {
		case strings.Contains(entry.Message, "got a slot after waiting"):
			gotSlot = entry.Message
		case strings.Contains(entry.Message, `"echo" "second"`) && strings.Contains(entry.Message, "exited"):
			secondExit = entry.Message
		case strings.Contains(entry.Message, "echo first") && strings.Contains(entry.Message, "exited"):
			firstExit = entry.Message
		}
	}

	assert.Contains(t, gotSlot, `"echo" "second"`)
	assert.Regexp(t, `after waiting (3\d\d|4\d\d)ms`, gotSlot)
	assert.Regexp(t, `\(waited (3\d\d|4\d\d)ms for a slot\)$`, secondExit)
	assert.NotContains(t, firstExit, "waited")
	assert.NotEmpty(t, firstExit)
}
