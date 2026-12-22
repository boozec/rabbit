// Package client is a Go client for Rabbit workers.
//
//	c, err := client.New("10.0.0.1:9001", client.WithToken("secret"))
//	if err != nil {
//		return err
//	}
//	defer c.Close()
//
//	code, err := c.Exec(ctx, []string{"ls", "-l", "/tmp"}, os.Stdout, os.Stderr)
//
// Errors returned by a worker are gRPC status errors: use `status.Code(err)`
// to tell, for example, a wrong token (`codes.Unauthenticated`) from a missing
// program (`codes.FailedPrecondition`).
package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/boozec/rabbit/pkg/rabbitpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// Metadata key used to send the worker token
const TokenKey = "x-rabbit-token"

// The worker can't be reached, so the command was not started. It is safe to
// try the same command on another worker.
var ErrUnavailable = errors.New("worker unavailable")

// No data from the worker for longer than the idle timeout. The command may
// have been started, and it is cancelled.
var ErrIdleTimeout = errors.New("no data from worker")

// `Client` talks to a single worker.
type Client struct {
	conn  *grpc.ClientConn
	rpc   rabbitpb.WorkerClient
	addr  string
	token string
	idle  time.Duration
}

// An option to customize a `Client`
type Option func(*Client)

// Send this token to the worker
func WithToken(token string) Option {
	return func(c *Client) { c.token = token }
}

// Give up when the worker is silent for this long, including while connecting.
// Zero (the default) waits forever.
func WithIdleTimeout(d time.Duration) Option {
	return func(c *Client) { c.idle = d }
}

// Create a client for the worker at `addr`. No connection is made until
// `Connect` or `Exec` is called.
func New(addr string, opts ...Option) (*Client, error) {
	c := &Client{addr: addr}
	for _, opt := range opts {
		opt(c)
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to create client for '%s': %w", addr, err)
	}
	c.conn = conn
	c.rpc = rabbitpb.NewWorkerClient(conn)

	return c, nil
}

// Address of the worker
func (c *Client) Addr() string {
	return c.addr
}

// Close the connection to the worker
func (c *Client) Close() error {
	return c.conn.Close()
}

// Connect to the worker. It returns `ErrUnavailable` if the worker can't be
// reached, so the caller can pick another one before running anything.
func (c *Client) Connect(ctx context.Context) error {
	if c.idle > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.idle)
		defer cancel()
	}

	c.conn.Connect()
	for {
		state := c.conn.GetState()
		switch state {
		case connectivity.Ready:
			return nil
		case connectivity.TransientFailure, connectivity.Shutdown:
			return fmt.Errorf("%w: %s", ErrUnavailable, c.addr)
		}

		if !c.conn.WaitForStateChange(ctx, state) {
			return fmt.Errorf("%w: %s: %v", ErrUnavailable, c.addr, ctx.Err())
		}
	}
}

// Run a command on the worker, writing its stdout and stderr as they arrive.
// It returns the exit code of the command: a non-zero one is not an error.
//
// Cancelling `ctx` kills the command on the worker.
func (c *Client) Exec(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
	if err := c.Connect(ctx); err != nil {
		return -1, err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if c.token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, TokenKey, c.token)
	}

	// The idle timer is reset on every message from the worker
	var timedOut atomic.Bool
	var timer *time.Timer
	if c.idle > 0 {
		timer = time.AfterFunc(c.idle, func() {
			timedOut.Store(true)
			cancel()
		})
		defer timer.Stop()
	}

	stream, err := c.rpc.Exec(ctx, &rabbitpb.ExecRequest{Args: args})
	if err != nil {
		return -1, c.wrap(err, &timedOut)
	}

	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return -1, errors.New("worker closed the stream before the command finished")
		}
		if err != nil {
			return -1, c.wrap(err, &timedOut)
		}

		if timer != nil {
			timer.Reset(c.idle)
		}

		switch ev := msg.Event.(type) {
		case *rabbitpb.ExecResponse_Stdout:
			_, err = stdout.Write(ev.Stdout)
		case *rabbitpb.ExecResponse_Stderr:
			_, err = stderr.Write(ev.Stderr)
		case *rabbitpb.ExecResponse_ExitCode:
			return int(ev.ExitCode), nil
		}
		if err != nil {
			return -1, fmt.Errorf("failed to write output: %w", err)
		}
	}
}

func (c *Client) wrap(err error, timedOut *atomic.Bool) error {
	if timedOut.Load() {
		return fmt.Errorf("%w for %s", ErrIdleTimeout, c.idle)
	}
	return err
}
