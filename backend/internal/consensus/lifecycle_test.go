package consensus

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"self-healing-cluster/backend/internal/models"
	pb "self-healing-cluster/backend/proto"
)

func TestExclusiveDirectoryOwnership(t *testing.T) {
	n := testNode(t)
	if other, err := New(n.cfg, offline{}); err == nil {
		other.Stop()
		t.Fatal("two nodes acquired the same data directory")
	}
	n.Stop()
	n.Stop()
	restarted, err := New(n.cfg, offline{})
	if err != nil {
		t.Fatalf("lock not released on Stop: %v", err)
	}
	t.Cleanup(restarted.Stop)
	if _, err := os.Stat(filepath.Join(n.cfg.DataDir, ".raft.lock")); err != nil {
		t.Fatalf("lock file must not be unlinked: %v", err)
	}
}

// This helper is invoked in a separate test process. Killing it must release
// the OS lock without requiring deletion of a stale sentinel file.
func TestDirectoryLockProcessHelper(t *testing.T) {
	if os.Getenv("RAFT_LOCK_HELPER") != "1" {
		return
	}
	dir := os.Getenv("RAFT_LOCK_DIRECTORY")
	n, err := New(models.Config{ID: "helper", Peers: map[string]string{"helper": "helper"}, DataDir: dir}, offline{})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	if err := os.WriteFile(filepath.Join(dir, "ready"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	// Deliberately do not Start: even a constructed, idle node owns its state.
	time.Sleep(time.Minute)
}

func TestDirectoryLockReleasedAfterProcessKill(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDirectoryLockProcessHelper$")
	cmd.Env = append(os.Environ(), "RAFT_LOCK_HELPER=1", "RAFT_LOCK_DIRECTORY="+dir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	t.Cleanup(func() {
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	deadline := time.Now().Add(8 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dir, "ready")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("child did not acquire directory lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cfg := models.Config{ID: "helper", Peers: map[string]string{"helper": "helper"}, DataDir: dir}
	if n, err := New(cfg, offline{}); err == nil {
		n.Stop()
		t.Fatal("cross-process ownership not enforced")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	waited = true
	n, err := New(cfg, offline{})
	if err != nil {
		t.Fatalf("crash left an unrecoverable lock: %v", err)
	}
	t.Cleanup(n.Stop)
}

func TestFailedConstructorReleasesOwnership(t *testing.T) {
	cfg := models.Config{ID: "a", Peers: map[string]string{"a": "a"}, DataDir: t.TempDir()}
	path := filepath.Join(cfg.DataDir, "state.json")
	if err := os.WriteFile(path, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if n, err := New(cfg, offline{}); err == nil {
		n.Stop()
		t.Fatal("corrupt state accepted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	n, err := New(cfg, offline{})
	if err != nil {
		t.Fatalf("constructor leaked ownership: %v", err)
	}
	t.Cleanup(n.Stop)
}

func TestStoppedNodeCannotMutatePersistentState(t *testing.T) {
	n := testNode(t)
	ctx := context.Background()
	if _, err := n.RequestVote(ctx, &pb.VoteRequest{Term: 1, CandidateId: "b"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); n.Stop() }()
	}
	wg.Wait()
	before, err := os.ReadFile(n.path)
	if err != nil {
		t.Fatal(err)
	}
	assertStopped := func(err error) {
		t.Helper()
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("expected ErrStopped, got %v", err)
		}
	}
	_, err = n.RequestVote(ctx, &pb.VoteRequest{Term: 99, CandidateId: "c"})
	assertStopped(err)
	_, err = n.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: 99, LeaderId: "b", Entries: []*pb.LogEntry{{Index: 1, Term: 99}}})
	assertStopped(err)
	_, err = n.TransferLeadership(ctx, &pb.TransferRequest{Term: 1, CurrentLeaderId: "b", TargetFollowerId: "a"})
	assertStopped(err)
	_, err = n.Submit(ctx, models.Command{Op: "set", Key: "x", Value: "bad"})
	assertStopped(err)
	assertStopped(n.Transfer(ctx, "b"))
	n.Start() // A stopped instance must not be resurrected.
	n.SetHealthy(true)
	after, err := os.ReadFile(n.path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("stopped node changed persisted state")
	}
	if s := n.Status(); s.Role != "stopped" || s.Healthy || s.Term != 1 {
		t.Fatalf("invalid stopped status: %+v", s)
	}
}

func TestCanceledProposalDoesNotAppend(t *testing.T) {
	n, err := New(models.Config{ID: "a", Peers: map[string]string{"a": "a"}, DataDir: t.TempDir()}, offline{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	n.deadline = time.Time{}
	n.campaign()
	before := n.Status().LogLength
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := n.Submit(ctx, models.Command{Op: "set", Key: "x", Value: "bad"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v", err)
	}
	if n.Status().LogLength != before {
		t.Fatal("already-canceled command entered log")
	}
}

func TestNodeOwnsMembershipCopy(t *testing.T) {
	peers := map[string]string{"a": "a", "b": "b", "c": "c"}
	n, err := New(models.Config{ID: "a", Peers: peers, DataDir: t.TempDir()}, offline{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	delete(peers, "b")
	peers["d"] = "d"
	if n.cfg.Peers["b"] != "b" || n.cfg.Peers["d"] != "" {
		t.Fatal("caller mutated node membership")
	}
}

type delayedVotes struct {
	offline
	started chan struct{}
	release chan struct{}
}

func (d *delayedVotes) RequestVote(context.Context, string, *pb.VoteRequest) (*pb.VoteResponse, error) {
	d.started <- struct{}{}
	<-d.release // Deliberately model a transport returning after cancellation.
	return &pb.VoteResponse{Term: 99}, nil
}

func TestStopWaitsForWorkersAndIgnoresLateReplies(t *testing.T) {
	d := &delayedVotes{started: make(chan struct{}, 2), release: make(chan struct{})}
	n, err := New(models.Config{ID: "a", Peers: map[string]string{"a": "a", "b": "b", "c": "c"}, DataDir: t.TempDir()}, d)
	if err != nil {
		t.Fatal(err)
	}
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(d.release) }); n.Stop() })
	n.deadline = time.Time{}
	n.campaign()
	for i := 0; i < 2; i++ {
		select {
		case <-d.started:
		case <-time.After(time.Second):
			t.Fatal("vote worker did not start")
		}
	}
	before, err := os.ReadFile(n.path)
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { n.Stop(); close(stopped) }()
	waitFor(t, func() bool { return n.Status().Role == "stopped" })
	select {
	case <-stopped:
		t.Fatal("Stop returned with active workers")
	default:
	}
	if other, err := New(n.cfg, offline{}); err == nil {
		other.Stop()
		t.Fatal("ownership released before workers finished")
	}
	release.Do(func() { close(d.release) })
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish after workers returned")
	}
	after, err := os.ReadFile(n.path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) || n.Status().Term != 1 {
		t.Fatal("late higher-term response mutated stopped node")
	}
}
