package consensus

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"self-healing-cluster/backend/internal/models"
	pb "self-healing-cluster/backend/proto"
	"testing"
	"time"
)

type offline struct{}

func (offline) RequestVote(context.Context, string, *pb.VoteRequest) (*pb.VoteResponse, error) {
	return nil, errors.New("offline")
}
func (offline) AppendEntries(context.Context, string, *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	return nil, errors.New("offline")
}
func (offline) TransferLeadership(context.Context, string, *pb.TransferRequest) (*pb.TransferResponse, error) {
	return nil, errors.New("offline")
}
func testNode(t *testing.T) *Node {
	t.Helper()
	n, err := New(models.Config{ID: "a", Peers: map[string]string{"a": "a", "b": "b", "c": "c"}, DataDir: t.TempDir()}, offline{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n
}
func TestVotePersistenceAndLogFreshness(t *testing.T) {
	n := testNode(t)
	ctx := context.Background()
	r, err := n.RequestVote(ctx, &pb.VoteRequest{Term: 1, CandidateId: "b"})
	if err != nil || !r.VoteGranted {
		t.Fatalf("%v %v", r, err)
	}
	n.Stop()
	restarted, err := New(n.cfg, offline{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restarted.Stop)
	r, err = restarted.RequestVote(ctx, &pb.VoteRequest{Term: 1, CandidateId: "c"})
	if err != nil || r.VoteGranted {
		t.Fatalf("double vote: %v %v", r, err)
	}
	_, err = restarted.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 2, LeaderId: "b", Entries: []*pb.LogEntry{{Index: 1, Term: 2}}})
	if err != nil {
		t.Fatal(err)
	}
	r, err = restarted.RequestVote(ctx, &pb.VoteRequest{Term: 3, CandidateId: "c"})
	if err != nil || r.VoteGranted || r.Term != 3 {
		t.Fatalf("stale candidate: %v %v", r, err)
	}
}
func TestAppendConflictCommitAndRestart(t *testing.T) {
	n := testNode(t)
	ctx := context.Background()
	command, _ := json.Marshal(models.Command{Op: "set", Key: "x", Value: "one"})
	r, err := n.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 1, LeaderId: "b", Entries: []*pb.LogEntry{{Index: 1, Term: 1, Command: command}, {Index: 2, Term: 1}}, LeaderCommit: 1})
	if err != nil || !r.Success {
		t.Fatalf("%v %v", r, err)
	}
	r, err = n.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 2, LeaderId: "c", PrevLogIndex: 1, PrevLogTerm: 1, Entries: []*pb.LogEntry{{Index: 2, Term: 2}}, LeaderCommit: 2})
	if err != nil || !r.Success || n.disk.Log[1].Term != 2 {
		t.Fatalf("conflict: %v %v", r, err)
	}
	_, err = n.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 3, LeaderId: "b", Entries: []*pb.LogEntry{{Index: 1, Term: 3}}})
	if err == nil {
		t.Fatal("overwrote committed entry")
	}
	n.Stop()
	restored, err := New(n.cfg, offline{})
	if err != nil {
		t.Fatal(err)
	}
	if restored.kv["x"] != "one" || restored.applied != 2 {
		t.Fatalf("bad replay: %+v", restored.Status())
	}
	t.Cleanup(restored.Stop)
}
func TestHeartbeatDoesNotCommitUnverifiedSuffix(t *testing.T) {
	n := testNode(t)
	ctx := context.Background()
	_, err := n.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 1, LeaderId: "b", Entries: []*pb.LogEntry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = n.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 2, LeaderId: "c", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if n.disk.Commit != 1 {
		t.Fatal("committed divergent suffix")
	}
}
func TestStorageFailureFailsClosed(t *testing.T) {
	n := testNode(t)
	n.path = filepath.Join(t.TempDir(), "missing", "state.json")
	_, err := n.RequestVote(context.Background(), &pb.VoteRequest{Term: 1, CandidateId: "b"})
	if err == nil {
		t.Fatal("acknowledged unpersisted vote")
	}
	if n.Status().StorageError == "" {
		t.Fatal("storage failure not exposed")
	}
	_, err = n.AppendEntries(context.Background(), &pb.AppendEntriesRequest{Term: 2, LeaderId: "b"})
	if err == nil {
		t.Fatal("faulted node acknowledged append")
	}
}
func TestCorruptStateRejected(t *testing.T) {
	n := testNode(t)
	n.Stop()
	if err := os.WriteFile(n.path, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(n.cfg, offline{}); err == nil {
		t.Fatal("corrupt state accepted")
	}
}
func TestTransferValidation(t *testing.T) {
	n := testNode(t)
	ctx := context.Background()
	_, err := n.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 2, LeaderId: "b", Entries: []*pb.LogEntry{{Index: 1, Term: 2}}})
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.TransferRequest{Term: 2, CurrentLeaderId: "b", TargetFollowerId: "a", LastLogIndex: 2, LastLogTerm: 2}
	r, _ := n.TransferLeadership(ctx, req)
	if r.Accepted {
		t.Fatal("lagging target accepted")
	}
	req.LastLogIndex = 1
	n.SetHealthy(false)
	r, _ = n.TransferLeadership(ctx, req)
	if r.Accepted {
		t.Fatal("unhealthy target accepted")
	}
	n.SetHealthy(true)
	r, _ = n.TransferLeadership(ctx, req)
	if !r.Accepted {
		t.Fatal("valid transfer rejected")
	}
	// Subsequent same-term heartbeats must not cancel the immediate election.
	_, _ = n.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 2, LeaderId: "b", PrevLogIndex: 1, PrevLogTerm: 2})
	if !n.forceElection {
		t.Fatal("heartbeat cancelled transfer")
	}
}
func TestSingleNodeAndNoQuorum(t *testing.T) {
	n, err := New(models.Config{ID: "a", Peers: map[string]string{"a": "a"}, DataDir: t.TempDir()}, offline{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	n.deadline = time.Time{}
	n.campaign()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err = n.Submit(ctx, models.Command{Op: "set", Key: "x", Value: "v"}); err != nil {
		t.Fatal(err)
	}
	r, err := n.Submit(ctx, models.Command{Op: "get", Key: "x"})
	if err != nil || r.Value != "v" {
		t.Fatalf("%+v %v", r, err)
	}
	isolated := testNode(t)
	isolated.mu.Lock()
	isolated.disk.Term = 1
	isolated.becomeLeaderLocked()
	isolated.mu.Unlock()
	short, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stop()
	_, err = isolated.Submit(short, models.Command{Op: "set", Key: "x", Value: "bad"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v", err)
	}
	if isolated.disk.Commit != 0 || len(isolated.kv) != 0 {
		t.Fatal("committed without quorum")
	}
}
