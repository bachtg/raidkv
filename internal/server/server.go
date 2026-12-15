package server

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	api "github.com/bachtg/raidkv/api/raidkv/v1"
	"github.com/bachtg/raidkv/internal/engine"
)

// Server = Engine + Grpc communication
type Server struct {
	api.UnimplementedKVServiceServer
	engine engine.Engine
	// Empty on the primary; on a backup, where writes go.
	primaryAddr string

	replication ReplicationMode
	// Shared with the replicationServer, which feeds it.
	acks *ackTracker
}

type Option func(*Server)

// WithPrimary makes the server a read-only backup of addr.
func WithPrimary(addr string) Option {
	return func(s *Server) { s.primaryAddr = addr }
}

// WithReplication sets when a primary acks a write. The default is async.
func WithReplication(mode ReplicationMode) Option {
	return func(s *Server) { s.replication = mode }
}

func New(e engine.Engine, opts ...Option) *Server {
	s := &Server{engine: e, acks: newAckTracker()}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *Server) rejectWrite() error {
	if s.primaryAddr == "" {
		return nil
	}
	return status.Errorf(codes.FailedPrecondition, "not primary: write to %s", s.primaryAddr)
}

// waitReplicated returns once the backup has the write that just finished,
// or right away in async mode.
func (s *Server) waitReplicated(ctx context.Context) error {
	if s.replication != ReplicationSync {
		return nil
	}

	// The engine does not say which seq a write got. LastSeq right after it
	// is that seq or later, so waiting for it is safe, at worst a little long.
	r, ok := s.engine.(interface{ LastSeq() int64 })
	if !ok {
		return status.Error(codes.FailedPrecondition, "sync replication needs the wal engine")
	}

	if err := s.acks.wait(ctx, r.LastSeq()); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

func (s *Server) Get(ctx context.Context, req *api.GetRequest) (*api.GetResponse, error) {
	value, err := s.engine.Get(req.GetKey())
	if err != nil {
		return nil, toStatus(err)
	}

	return &api.GetResponse{
		Value: value,
	}, nil
}

func (s *Server) Put(ctx context.Context, req *api.PutRequest) (*api.PutResponse, error) {
	if err := s.rejectWrite(); err != nil {
		return nil, err
	}
	err := s.engine.Put(req.GetKey(), req.GetValue())
	if err != nil {
		return nil, toStatus(err)
	}
	if err := s.waitReplicated(ctx); err != nil {
		return nil, err
	}

	return &api.PutResponse{}, nil
}

func (s *Server) Delete(ctx context.Context, req *api.DeleteRequest) (*api.DeleteResponse, error) {
	if err := s.rejectWrite(); err != nil {
		return nil, err
	}
	err := s.engine.Delete(req.GetKey())
	if err != nil {
		return nil, toStatus(err)
	}
	if err := s.waitReplicated(ctx); err != nil {
		return nil, err
	}

	return &api.DeleteResponse{}, nil
}
