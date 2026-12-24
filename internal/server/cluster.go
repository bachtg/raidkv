package server

import (
	"context"
	"errors"
	"fmt"

	"buf.build/go/protovalidate"
	pvinterceptor "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/protovalidate"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	api "github.com/bachtg/raidkv/api/raidkv/v1"
	"github.com/bachtg/raidkv/internal/cluster"
)

// clusterServer serves the same KVService as Server, from a raft node instead
// of an engine.
type clusterServer struct {
	api.UnimplementedKVServiceServer
	node *cluster.Node
}

// NewClusterGRPCServer returns a gRPC server for one node of a raft cluster.
func NewClusterGRPCServer(node *cluster.Node) (*grpc.Server, error) {
	validator, err := protovalidate.New()
	if err != nil {
		return nil, fmt.Errorf("create validator: %w", err)
	}

	g := grpc.NewServer(
		grpc.UnaryInterceptor(pvinterceptor.UnaryServerInterceptor(validator)),
	)
	api.RegisterKVServiceServer(g, &clusterServer{node: node})

	return g, nil
}

func (s *clusterServer) Get(_ context.Context, req *api.GetRequest) (*api.GetResponse, error) {
	value, err := s.node.Get(req.GetKey())
	if err != nil {
		return nil, clusterToStatus(err)
	}

	return &api.GetResponse{
		Value: value,
	}, nil
}

func (s *clusterServer) Put(ctx context.Context, req *api.PutRequest) (*api.PutResponse, error) {
	if err := s.node.Put(ctx, req.GetKey(), req.GetValue()); err != nil {
		return nil, clusterToStatus(err)
	}

	return &api.PutResponse{}, nil
}

func (s *clusterServer) Delete(ctx context.Context, req *api.DeleteRequest) (*api.DeleteResponse, error) {
	if err := s.node.Delete(ctx, req.GetKey()); err != nil {
		return nil, clusterToStatus(err)
	}

	return &api.DeleteResponse{}, nil
}

// clusterToStatus is toStatus plus the errors only raft returns.
func clusterToStatus(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, raft.ErrNotLeader):
		return status.Error(codes.FailedPrecondition, "not leader")
	case errors.Is(err, raft.ErrLeadershipLost),
		errors.Is(err, raft.ErrRaftShutdown),
		errors.Is(err, raft.ErrEnqueueTimeout):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return toStatus(err)
	}
}
