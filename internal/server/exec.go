package server

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"time"

	"github.com/boozec/rabbit/pkg/rabbitpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Size of the stdout and stderr chunks sent to the runner
const chunkSize = 32 << 10

// Send the output of a command on the stream. Stdout and stderr are copied by
// different goroutines, so the sends are serialized.
type streamWriter struct {
	mu     *sync.Mutex
	stream rabbitpb.Worker_ExecServer
	stderr bool
	cancel context.CancelFunc
}

func (w *streamWriter) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		n := min(len(p), chunkSize)

		msg := &rabbitpb.ExecResponse{}
		if w.stderr {
			msg.Event = &rabbitpb.ExecResponse_Stderr{Stderr: p[:n]}
		} else {
			msg.Event = &rabbitpb.ExecResponse_Stdout{Stdout: p[:n]}
		}

		w.mu.Lock()
		err := w.stream.Send(msg)
		w.mu.Unlock()
		if err != nil {
			// The runner is gone: stop the process
			w.cancel()
			return total, err
		}

		total += n
		p = p[n:]
	}
	return total, nil
}

// Run a command and stream its output back. The command is killed when the
// runner cancels the call, when it runs longer than `MaxRuntime`, or when the
// server stops.
func (s *Server) Exec(req *rabbitpb.ExecRequest, stream rabbitpb.Worker_ExecServer) error {
	args := req.GetArgs()
	if len(args) == 0 || args[0] == "" {
		return status.Error(codes.InvalidArgument, "empty command")
	}

	release, waited, err := s.acquire(stream.Context(), args)
	if err != nil {
		return err
	}
	defer release()

	// Said at the end of the log lines of a command that had to wait
	note := ""
	if waited > 0 {
		note = fmt.Sprintf(" (waited %s for a slot)", waited)
	}

	remoteAddr := "unknown"
	if p, ok := peer.FromContext(stream.Context()); ok {
		remoteAddr = p.Addr.String()
	}

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	if s.MaxRuntime > 0 {
		var cancelTimeout context.CancelFunc
		ctx, cancelTimeout = context.WithTimeout(ctx, s.MaxRuntime)
		defer cancelTimeout()
	}

	var mu sync.Mutex
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Stdout = &streamWriter{mu: &mu, stream: stream, cancel: cancel}
	cmd.Stderr = &streamWriter{mu: &mu, stream: stream, stderr: true, cancel: cancel}
	cmd.WaitDelay = 2 * time.Second
	setupProcess(cmd)

	s.Logger.Sugar().Infof("executing %q for %s", args, remoteAddr)
	start := time.Now()
	err = cmd.Run()
	elapsed := time.Since(start).Round(time.Millisecond)

	var ee *exec.ExitError
	switch {
	case err != nil && ctx.Err() != nil:
		return s.stopped(stream.Context(), ctx, args, elapsed, note)
	case errors.As(err, &ee):
		return s.sendExit(stream, &mu, exitCode(ee.ProcessState), args, elapsed, note)
	case err != nil:
		s.Logger.Sugar().Warnf("failed to start %q: %v", args, err)
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return s.sendExit(stream, &mu, 0, args, elapsed, note)
}

// Wait for a free slot, so no more than `MaxJobs` commands run at the same
// time. Return the function that frees the slot, and how long the call waited
// (zero if a slot was free). A call cancelled while it waits never runs
// anything.
func (s *Server) acquire(ctx context.Context, args []string) (func(), time.Duration, error) {
	s.Lock()
	slots := s.slots
	s.Unlock()

	if slots == nil {
		return func() {}, 0, nil
	}

	release := func() { <-slots }

	select {
	case slots <- struct{}{}:
		return release, 0, nil
	default:
	}

	s.Logger.Sugar().Infof("command %q is waiting for a free slot (%d running)", args, cap(slots))

	start := time.Now()
	select {
	case slots <- struct{}{}:
		// Never zero, so a call that waited is always noticed
		waited := max(time.Since(start).Round(time.Millisecond), time.Millisecond)
		s.Logger.Sugar().Infof("command %q got a slot after waiting %s", args, waited)
		return release, waited, nil
	case <-ctx.Done():
		waited := time.Since(start).Round(time.Millisecond)
		s.Logger.Sugar().Infof("command %q cancelled after waiting %s for a slot: %v", args, waited, ctx.Err())
		return nil, waited, status.FromContextError(ctx.Err()).Err()
	}
}

// Explain why a command was stopped before its end
func (s *Server) stopped(streamCtx, ctx context.Context, args []string, elapsed time.Duration, note string) error {
	switch {
	case streamCtx.Err() != nil:
		s.Logger.Sugar().Infof("command %q cancelled after %s%s: %v", args, elapsed, note, streamCtx.Err())
		return status.FromContextError(streamCtx.Err()).Err()
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		s.Logger.Sugar().Warnf("command %q killed after %s%s: timed out", args, elapsed, note)
		return status.Error(codes.DeadlineExceeded, fmt.Sprintf("command timed out after %s", s.MaxRuntime))
	}
	return status.Error(codes.Canceled, "failed to send output")
}

func (s *Server) sendExit(stream rabbitpb.Worker_ExecServer, mu *sync.Mutex, code int32, args []string, elapsed time.Duration, note string) error {
	s.Logger.Sugar().Infof("command %q exited with code %d after %s%s", args, code, elapsed, note)

	mu.Lock()
	defer mu.Unlock()
	return stream.Send(&rabbitpb.ExecResponse{Event: &rabbitpb.ExecResponse_ExitCode{ExitCode: code}})
}
