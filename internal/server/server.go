package server

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/boozec/rabbit/internal/logging"
	"go.uber.org/zap"
)

// A network ID is represented by a string
type NetworkID string

// This type represents the function that serves a connection after the
// handshake. The context is cancelled when the server stops.
type NetworkServeFunc func(ctx context.Context, conn net.Conn) error

// This type represent the callback function invokes every new handshake between
// two peers
type NetworkHandshakeFunc func(conn net.Conn) error

type NetworkOpts struct {
	ListenAddr  string
	RetryDelay  time.Duration
	HandshakeFn NetworkHandshakeFunc
	ServeFn     NetworkServeFunc
	Logger      *zap.Logger

	// Token, if not empty, must be sent by runners in every request.
	Token string
	// MaxRuntime bounds every command execution (0 means no limit).
	MaxRuntime time.Duration
}

type Server struct {
	sync.Mutex
	NetworkOpts

	listener    net.Listener
	connections map[NetworkID]net.Conn

	// quit is used to signal the server to stop accepting new connections.
	// When this channel is closed, the Start() loop detects it and
	// initiates the shutdown sequence.
	quit chan struct{}

	// done is used to notify the caller that the server has fully shut down.
	// It is closed at the very end of the Start() function, ensuring all
	// cleanup in that goroutine (like closing the listener) is finished.
	done chan struct{}

	stopOnce sync.Once

	// ctx is cancelled on Stop and kills running commands.
	ctx    context.Context
	cancel context.CancelFunc

	// wg tracks active goroutine connections
	wg sync.WaitGroup
}

func NewServer(addr string) *Server {
	logger, _ := logging.GetLogger()
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		ctx:         ctx,
		cancel:      cancel,
		connections: make(map[NetworkID]net.Conn),
		quit:        make(chan struct{}),
		done:        make(chan struct{}),
		NetworkOpts: NetworkOpts{
			ListenAddr:  addr,
			RetryDelay:  time.Millisecond * 100,
			HandshakeFn: DefaultHandshakeFn,
			Logger:      logger,
			MaxRuntime:  5 * time.Minute,
		},
	}
	s.ServeFn = s.serveExec
	return s
}

func DefaultHandshakeFn(conn net.Conn) error {
	return nil
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.ListenAddr)
	if err != nil {
		return err
	}

	s.Lock()
	s.listener = ln
	s.Unlock()

	defer close(s.done)
	s.Logger.Sugar().Infof("server started on %s", ln.Addr().String())

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return nil // Normal shutdown
			default:
				return err
			}
		}

		s.wg.Add(1)
		go s.handleConnection(conn)
	}
}

// Get the listening address, or an empty string if not listening yet
func (s *Server) Addr() string {
	s.Lock()
	defer s.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Server) Stop() error {
	s.stopOnce.Do(func() {
		close(s.quit)
		s.cancel()
		s.Lock()
		if s.listener != nil {
			s.listener.Close()

			// Close active connections to force handleConnection to exit
			for _, c := range s.connections {
				c.Close()
			}
		}
		s.Unlock()
	})

	<-s.done
	s.wg.Wait() // Ensure all connection logging is finished

	return nil
}

func (s *Server) handleConnection(conn net.Conn) {
	defer s.wg.Done()

	remoteAddr := conn.RemoteAddr().String()
	remoteID := NetworkID(remoteAddr)

	s.Lock()
	s.connections[remoteID] = conn
	s.Unlock()

	defer func() {
		s.removeConnection(remoteID)
		conn.Close()
		s.Logger.Sugar().Infof("connection to %s closed", remoteAddr)
	}()

	s.Lock()
	hFn := s.HandshakeFn
	s.Unlock()

	if hFn != nil {
		if err := hFn(conn); err != nil {
			s.Logger.Sugar().Errorf("handshake failed: %v", err)
			return // defer handles removal/closing
		}
	}

	s.Logger.Sugar().Infof("connected to %s", remoteAddr)

	s.serve(conn)
}

func (s *Server) removeConnection(id NetworkID) {
	s.Lock()
	delete(s.connections, id)
	s.Unlock()
}

// Run the connection handler and log how it ended
func (s *Server) serve(conn net.Conn) {
	s.Lock()
	fn := s.ServeFn
	s.Unlock()
	if fn == nil {
		return
	}
	remoteAddr := conn.RemoteAddr().String()
	if err := fn(s.ctx, conn); err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		s.Logger.Sugar().Warnf("connection %s: %v", remoteAddr, err)
	}
}
