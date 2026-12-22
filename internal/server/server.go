package server

import (
	"crypto/subtle"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/boozec/rabbit/internal/logging"
	"github.com/boozec/rabbit/pkg/client"
	"github.com/boozec/rabbit/pkg/rabbitpb"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// `Server` is a worker: it serves the `rabbit.v1.Worker` gRPC service.
type Server struct {
	rabbitpb.UnimplementedWorkerServer
	sync.Mutex

	ListenAddr string
	Logger     *zap.Logger

	// Token, if not empty, must be sent by runners in every call
	Token string
	// MaxRuntime bounds every command execution (0 means no limit)
	MaxRuntime time.Duration
	// MaxJobs is how many commands can run at the same time, the others wait
	// for a free slot (0 means no limit)
	MaxJobs int

	listener net.Listener
	grpc     *grpc.Server

	// One token for every running command, nil if there is no limit
	slots chan struct{}
}

// Initialize a new worker listening on `addr`
func NewServer(addr string) *Server {
	logger, err := logging.GetLogger()
	if err != nil {
		logger = zap.NewNop()
	}

	s := &Server{
		ListenAddr: addr,
		Logger:     logger,
		MaxRuntime: 5 * time.Minute,
		MaxJobs:    10,
	}
	s.grpc = grpc.NewServer(grpc.StreamInterceptor(s.checkToken))
	rabbitpb.RegisterWorkerServer(s.grpc, s)

	return s
}

// Reject the calls whose token doesn't match the one of the worker. A call
// with a token is also rejected by a worker without one, so a runner never
// believes to be talking to a protected worker when it is not.
func (s *Server) checkToken(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	var got string
	if md, ok := metadata.FromIncomingContext(ss.Context()); ok {
		if values := md.Get(client.TokenKey); len(values) > 0 {
			got = values[0]
		}
	}

	switch {
	case s.Token == "" && got != "":
		s.Logger.Sugar().Warnf("call to %s with a token, but the worker has none", info.FullMethod)
		return status.Error(codes.Unauthenticated, "unexpected token: the worker has no token")
	case s.Token != "" && subtle.ConstantTimeCompare([]byte(got), []byte(s.Token)) != 1:
		s.Logger.Sugar().Warnf("unauthorized call to %s", info.FullMethod)
		return status.Error(codes.Unauthenticated, "unauthorized")
	}

	return handler(srv, ss)
}

// Listen and serve until `Stop` is called
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.ListenAddr)
	if err != nil {
		return err
	}

	s.Lock()
	s.listener = ln
	if s.MaxJobs > 0 {
		s.slots = make(chan struct{}, s.MaxJobs)
	}
	s.Unlock()

	s.Logger.Sugar().Infof("server started on %s", ln.Addr().String())

	if err := s.grpc.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// Stop the server, killing the commands still running
func (s *Server) Stop() error {
	s.grpc.Stop()
	return nil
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
