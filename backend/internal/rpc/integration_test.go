package rpc

import (
	"context"
	"fmt"
	"google.golang.org/grpc"
	"net"
	"net/http/httptest"
	"path/filepath"
	"self-healing-cluster/backend/internal/consensus"
	"self-healing-cluster/backend/internal/models"
	"self-healing-cluster/backend/internal/telemetry"
	pb "self-healing-cluster/backend/proto"
	"strings"
	"testing"
	"time"
)

type cluster struct {
	nodes      []*consensus.Node
	servers    []*grpc.Server
	transports []*Transport
	configs    []models.Config
	stopped    map[int]bool
}

func startCluster(t *testing.T, count int) *cluster {
	t.Helper()
	// Register TempDir cleanup first: LIFO cleanup must stop every node and
	// release its directory lock before attempting to delete the files.
	dataRoot := t.TempDir()
	peers := map[string]string{}
	listeners := []net.Listener{}
	for i := 0; i < count; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		peers[fmt.Sprint(i)] = l.Addr().String()
	}
	c := &cluster{stopped: map[int]bool{}}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
		for _, tr := range c.transports {
			tr.Close()
		}
		for _, l := range listeners {
			_ = l.Close()
		}
	})
	for i := 0; i < count; i++ {
		id := fmt.Sprint(i)
		tr, err := NewTransport(peers, id)
		if err != nil {
			t.Fatal(err)
		}
		c.transports = append(c.transports, tr)
		cfg := models.Config{ID: id, Peers: peers, DataDir: filepath.Join(dataRoot, id), Heartbeat: 30 * time.Millisecond, ElectionMin: 240 * time.Millisecond, ElectionMax: 480 * time.Millisecond, RPCTimeout: 150 * time.Millisecond}
		n, err := consensus.New(cfg, tr)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, n)
		c.configs = append(c.configs, cfg)
		s := grpc.NewServer()
		c.servers = append(c.servers, s)
		pb.RegisterRaftServiceServer(s, &Server{Node: n})
		go func(s *grpc.Server, l net.Listener) { _ = s.Serve(l) }(s, listeners[i])
		n.Start()
	}
	return c
}
func (c *cluster) stop(i int) {
	if c.stopped[i] {
		return
	}
	c.stopped[i] = true
	c.servers[i].Stop()
	c.nodes[i].Stop()
}

func (c *cluster) restart(t *testing.T, i int) {
	t.Helper()
	if !c.stopped[i] {
		t.Fatal("restart requires a stopped node")
	}
	cfg := c.configs[i]
	l, err := net.Listen("tcp", cfg.Peers[cfg.ID])
	if err != nil {
		t.Fatal(err)
	}
	n, err := consensus.New(cfg, c.transports[i])
	if err != nil {
		_ = l.Close()
		t.Fatal(err)
	}
	s := grpc.NewServer()
	pb.RegisterRaftServiceServer(s, &Server{Node: n})
	c.nodes[i], c.servers[i], c.stopped[i] = n, s, false
	go func() { _ = s.Serve(l) }()
	n.Start()
}

func TestClusterFullRestartPreservesCommittedData(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.leader(t, -1)
	written := submit(t, c.nodes[leader], models.Command{Op: "set", Key: "restart", Value: "durable"})
	eventually(t, 3*time.Second, func() bool {
		for _, n := range c.nodes {
			if n.Status().CommitIndex < written.Index {
				return false
			}
		}
		return true
	})
	for i := range c.nodes {
		c.stop(i)
	}
	for i := range c.nodes {
		c.restart(t, i)
	}
	leader = c.leader(t, -1)
	r := submit(t, c.nodes[leader], models.Command{Op: "get", Key: "restart"})
	if !r.Found || r.Value != "durable" {
		t.Fatalf("lost data after whole-cluster restart: %+v", r)
	}
	// A restarted follower must catch up with entries committed while offline.
	follower := (leader + 1) % 3
	c.stop(follower)
	written = submit(t, c.nodes[leader], models.Command{Op: "set", Key: "offline", Value: "catch-up"})
	c.restart(t, follower)
	eventually(t, 5*time.Second, func() bool { return c.nodes[follower].Status().CommitIndex >= written.Index })
}
func eventually(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	end := time.Now().Add(timeout)
	for time.Now().Before(end) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition did not become true before deadline")
}
func (c *cluster) leader(t *testing.T, exclude int) int {
	t.Helper()
	leader := -1
	eventually(t, 6*time.Second, func() bool {
		count := 0
		for i, n := range c.nodes {
			if i == exclude || c.stopped[i] {
				continue
			}
			if n.Status().Role == "leader" {
				leader = i
				count++
			}
		}
		return count == 1
	})
	return leader
}
func submit(t *testing.T, n *consensus.Node, cmd models.Command) models.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	r, err := n.Submit(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func TestClusterReplicationTransferAndCrash(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.leader(t, -1)
	result := submit(t, c.nodes[leader], models.Command{Op: "set", Key: "key", Value: "durable"})
	eventually(t, 3*time.Second, func() bool {
		for _, n := range c.nodes {
			if n.Status().CommitIndex < result.Index {
				return false
			}
		}
		return true
	})
	target := (leader + 1) % 3
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if err := c.nodes[leader].Transfer(ctx, fmt.Sprint(target)); err != nil {
		t.Fatal(err)
	}
	if c.nodes[target].Status().Role != "leader" {
		t.Fatal("target did not win leadership")
	}
	r := submit(t, c.nodes[target], models.Command{Op: "get", Key: "key"})
	if !r.Found || r.Value != "durable" {
		t.Fatalf("lost value: %+v", r)
	}
	c.stop(target)
	replacement := c.leader(t, target)
	r = submit(t, c.nodes[replacement], models.Command{Op: "get", Key: "key"})
	if r.Value != "durable" {
		t.Fatal("lost committed data after crash")
	}
	c.stop((replacement + 1) % 3)
	// Stop every node other than replacement: no minority write may succeed.
	for i := range c.nodes {
		if i != replacement {
			c.stop(i)
		}
	}
	short, stop := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer stop()
	if _, err := c.nodes[replacement].Submit(short, models.Command{Op: "set", Key: "unsafe", Value: "no"}); err == nil {
		t.Fatal("minority committed")
	}
}
func TestTelemetryAutomaticallyTransfers(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.leader(t, -1)
	submit(t, c.nodes[leader], models.Command{Op: "set", Key: "before", Value: "healing"})
	m := telemetry.New(c.nodes[leader], telemetry.Config{Enabled: true, Interval: 20 * time.Millisecond, Consecutive: 2, Cooldown: time.Second, MaxDelay: time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); m.Run(ctx) }()
	defer func() { cancel(); <-done }()
	m.Force(true)
	eventually(t, 5*time.Second, func() bool { return m.Snapshot().TransferSuccesses > 0 })
	next := c.leader(t, leader)
	if next == leader {
		t.Fatal("leader unchanged")
	}
	r := submit(t, c.nodes[next], models.Command{Op: "get", Key: "before"})
	if r.Value != "healing" {
		t.Fatal("data lost during healing")
	}
	m.Force(false)
	eventually(t, time.Second, func() bool { return !m.Snapshot().Degraded })
}
func TestFiveNodeCluster(t *testing.T) {
	c := startCluster(t, 5)
	leader := c.leader(t, -1)
	submit(t, c.nodes[leader], models.Command{Op: "set", Key: "five", Value: "nodes"})
	c.stop(leader)
	c.stop((leader + 1) % 5)
	replacement := c.leader(t, leader)
	r := submit(t, c.nodes[replacement], models.Command{Op: "get", Key: "five"})
	if r.Value != "nodes" {
		t.Fatal("five-node cluster lost data")
	}
}
func TestHTTPValidationAndChaosOptIn(t *testing.T) {
	c := startCluster(t, 3)
	n := c.nodes[c.leader(t, -1)]
	m := telemetry.New(n, telemetry.Config{})
	h := Handler(n, m, "", false)
	for _, body := range []string{`{"op":"bad","key":"x"}`, `{"op":"set","key":"x","unknown":1}`, `{"op":"get","key":"x"} {}`} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/api/command", strings.NewReader(body))
		h.ServeHTTP(w, r)
		if w.Code != 400 {
			t.Fatalf("expected 400, got %d: %s", w.Code, w.Body.String())
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/api/chaos", strings.NewReader(`{"degraded":true}`)))
	if w.Code != 404 {
		t.Fatalf("chaos enabled by default: %d", w.Code)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/status", nil))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
}
