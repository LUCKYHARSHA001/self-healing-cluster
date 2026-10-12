package rpc

import (
	"context"
	"fmt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"self-healing-cluster/backend/internal/consensus"
	pb "self-healing-cluster/backend/proto"
)

type Transport struct {
	clients     map[string]pb.RaftServiceClient
	connections []*grpc.ClientConn
}

func NewTransport(peers map[string]string, self string) (*Transport, error) {
	t := &Transport{clients: make(map[string]pb.RaftServiceClient)}
	for id, addr := range peers {
		if id == self {
			continue
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Close()
			return nil, fmt.Errorf("peer %s: %w", id, err)
		}
		t.connections = append(t.connections, conn)
		t.clients[id] = pb.NewRaftServiceClient(conn)
	}
	return t, nil
}
func (t *Transport) Close() {
	for _, c := range t.connections {
		_ = c.Close()
	}
}
func (t *Transport) RequestVote(ctx context.Context, id string, r *pb.VoteRequest) (*pb.VoteResponse, error) {
	c, ok := t.clients[id]
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", id)
	}
	return c.RequestVote(ctx, r)
}
func (t *Transport) AppendEntries(ctx context.Context, id string, r *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	c, ok := t.clients[id]
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", id)
	}
	return c.AppendEntries(ctx, r)
}
func (t *Transport) TransferLeadership(ctx context.Context, id string, r *pb.TransferRequest) (*pb.TransferResponse, error) {
	c, ok := t.clients[id]
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", id)
	}
	return c.TransferLeadership(ctx, r)
}

type Server struct {
	pb.UnimplementedRaftServiceServer
	Node *consensus.Node
}

func (s *Server) RequestVote(ctx context.Context, r *pb.VoteRequest) (*pb.VoteResponse, error) {
	return s.Node.RequestVote(ctx, r)
}
func (s *Server) AppendEntries(ctx context.Context, r *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	return s.Node.AppendEntries(ctx, r)
}
func (s *Server) TransferLeadership(ctx context.Context, r *pb.TransferRequest) (*pb.TransferResponse, error) {
	return s.Node.TransferLeadership(ctx, r)
}
