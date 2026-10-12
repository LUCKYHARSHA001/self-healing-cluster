package consensus

import (
	"context"
	"errors"
	"fmt"
	"self-healing-cluster/backend/internal/models"
	pb "self-healing-cluster/backend/proto"
	"sync"
	"testing"
	"time"
)

type network struct {
	mu       sync.RWMutex
	nodes    map[string]*Node
	isolated string
}
type link struct {
	net  *network
	from string
}

func (l link) destination(id string) (*Node, error) {
	l.net.mu.RLock()
	defer l.net.mu.RUnlock()
	if l.net.isolated == id || l.net.isolated == l.from {
		return nil, errors.New("partition")
	}
	n := l.net.nodes[id]
	if n == nil {
		return nil, errors.New("offline")
	}
	return n, nil
}
func (l link) RequestVote(ctx context.Context, id string, r *pb.VoteRequest) (*pb.VoteResponse, error) {
	n, err := l.destination(id)
	if err != nil {
		return nil, err
	}
	return n.RequestVote(ctx, r)
}
func (l link) AppendEntries(ctx context.Context, id string, r *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	n, err := l.destination(id)
	if err != nil {
		return nil, err
	}
	return n.AppendEntries(ctx, r)
}
func (l link) TransferLeadership(ctx context.Context, id string, r *pb.TransferRequest) (*pb.TransferResponse, error) {
	n, err := l.destination(id)
	if err != nil {
		return nil, err
	}
	return n.TransferLeadership(ctx, r)
}
func waitFor(t *testing.T, fn func() bool) {
	t.Helper()
	end := time.Now().Add(6 * time.Second)
	for time.Now().Before(end) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out")
}

func TestPartitionRejoinRepairsUncommittedSuffix(t *testing.T) {
	net := &network{nodes: map[string]*Node{}}
	peers := map[string]string{"a": "a", "b": "b", "c": "c"}
	for id := range peers {
		n, err := New(models.Config{ID: id, Peers: peers, DataDir: t.TempDir(), Heartbeat: 30 * time.Millisecond, ElectionMin: 240 * time.Millisecond, ElectionMax: 480 * time.Millisecond}, link{net: net, from: id})
		if err != nil {
			t.Fatal(err)
		}
		net.nodes[id] = n
	}
	for _, n := range net.nodes {
		n.Start()
	}
	defer func() {
		for _, n := range net.nodes {
			n.Stop()
		}
	}()
	leader := ""
	waitFor(t, func() bool {
		for id, n := range net.nodes {
			if n.Status().Role == "leader" {
				leader = id
				return true
			}
		}
		return false
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := net.nodes[leader].Submit(ctx, models.Command{Op: "set", Key: "safe", Value: "committed"}); err != nil {
		t.Fatal(err)
	}
	net.mu.Lock()
	net.isolated = leader
	net.mu.Unlock()
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	_, err := net.nodes[leader].Submit(short, models.Command{Op: "set", Key: "divergent", Value: "must disappear"})
	stop()
	if err == nil {
		t.Fatal("isolated leader committed")
	}
	replacement := ""
	waitFor(t, func() bool {
		for id, n := range net.nodes {
			if id != leader && n.Status().Role == "leader" {
				replacement = id
				return true
			}
		}
		return false
	})
	committed, err := net.nodes[replacement].Submit(ctx, models.Command{Op: "set", Key: "after", Value: "majority"})
	if err != nil {
		t.Fatal(err)
	}
	net.mu.Lock()
	net.isolated = ""
	net.mu.Unlock()
	waitFor(t, func() bool {
		for _, n := range net.nodes {
			n.mu.Lock()
			ok := n.disk.Commit >= committed.Index && n.kv["after"] == "majority" && n.kv["safe"] == "committed" && n.kv["divergent"] == ""
			n.mu.Unlock()
			if !ok {
				return false
			}
		}
		return true
	})
	for id, n := range net.nodes {
		t.Log(fmt.Sprintf("%s: %+v", id, n.Status()))
	}
}

func TestStepDownInvalidatesClientWaiters(t *testing.T) {
	n := testNode(t)
	n.role = "leader"
	n.disk.Term = 1
	n.pending[1] = make(chan models.Result, 1)
	if err := n.stepDownLocked(2, "b"); err != nil {
		t.Fatal(err)
	}
	if len(n.pending) != 0 {
		t.Fatal("old client waiter survived leadership change")
	}
}
