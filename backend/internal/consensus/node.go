// Package consensus implements a static-membership Raft research prototype.
package consensus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"time"

	"self-healing-cluster/backend/internal/models"
	pb "self-healing-cluster/backend/proto"
)

var ErrNotLeader = errors.New("not leader or leadership changed; outcome may be unknown")
var ErrTransfer = errors.New("leadership transfer in progress")
var ErrStopped = errors.New("node stopped")

type Transport interface {
	RequestVote(context.Context, string, *pb.VoteRequest) (*pb.VoteResponse, error)
	AppendEntries(context.Context, string, *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error)
	TransferLeadership(context.Context, string, *pb.TransferRequest) (*pb.TransferResponse, error)
}

type Node struct {
	mu                    sync.Mutex
	cfg                   models.Config
	transport             Transport
	disk                  diskState
	path                  string
	role, leader          string
	applied               uint64
	kv                    map[string]string
	next, match           map[string]uint64
	peers                 map[string]models.PeerStatus
	busy                  map[string]bool
	pending               map[uint64]chan models.Result
	deadline, leaderSince time.Time
	healthy, transferring bool
	forceElection         bool
	fault                 error
	events                []models.Event
	ctx                   context.Context
	cancel                context.CancelFunc
	done                  chan struct{}
	workers               sync.WaitGroup
	start                 sync.Once
	stop                  sync.Once
	stopped               bool
	ownership             *os.File
}

func New(cfg models.Config, transport Transport) (*Node, error) {
	// Configuration belongs to the node after construction, not its caller.
	cfg.Peers = maps.Clone(cfg.Peers)
	cfg.Defaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if transport == nil {
		return nil, errors.New("transport required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		return nil, err
	}
	ownership, err := lockDirectory(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	keepLock := false
	defer func() {
		if !keepLock {
			_ = ownership.Close()
		}
	}()
	path := filepath.Join(cfg.DataDir, "state.json")
	s, err := load(path)
	if err != nil {
		return nil, err
	}
	if s.ID != "" && (s.ID != cfg.ID || !reflect.DeepEqual(s.Peers, cfg.Peers)) {
		return nil, errors.New("persisted identity/membership differs from configuration")
	}
	s.ID, s.Peers = cfg.ID, cfg.Peers
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{cfg: cfg, transport: transport, disk: s, path: path, role: "follower", healthy: true,
		kv: make(map[string]string), next: make(map[string]uint64), match: make(map[string]uint64),
		peers: make(map[string]models.PeerStatus), busy: make(map[string]bool), pending: make(map[uint64]chan models.Result),
		ctx: ctx, cancel: cancel, done: make(chan struct{}), ownership: ownership}
	// Validate commands before replaying any persisted state.
	for _, e := range s.Log {
		if err := validateEntry(e); err != nil {
			cancel()
			return nil, err
		}
	}
	n.applyLocked()
	n.resetLocked()
	keepLock = true
	return n, nil
}

func (n *Node) Start() { n.start.Do(func() { go n.run() }) }

// Stop is terminal and safe to call concurrently, including before Start.
// Release ownership only after all possible persistence writers are quiescent.
func (n *Node) Stop() {
	n.stop.Do(func() {
		n.mu.Lock()
		n.stopped = true
		n.role, n.leader = "stopped", ""
		n.transferring, n.forceElection = false, false
		n.pending = make(map[uint64]chan models.Result)
		n.cancel()
		n.mu.Unlock()
		n.Start()
		<-n.done
		n.workers.Wait()
		_ = n.ownership.Close()
	})
}

func (n *Node) availableLocked(ctx context.Context) error {
	if n.stopped {
		return ErrStopped
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return n.fault
}
func (n *Node) resetLocked() {
	n.deadline = time.Now().Add(n.cfg.ElectionMin + time.Duration(rand.Int64N(int64(n.cfg.ElectionMax-n.cfg.ElectionMin))))
}
func (n *Node) lastLocked() uint64 { return uint64(len(n.disk.Log)) }
func (n *Node) termLocked(index uint64) uint64 {
	if index == 0 {
		return 0
	}
	return n.disk.Log[index-1].Term
}
func (n *Node) majority() int { return len(n.cfg.Peers)/2 + 1 }
func (n *Node) eventLocked(kind, detail string) {
	n.events = append(n.events, models.Event{Time: time.Now(), Type: kind, Detail: detail})
	if len(n.events) > 100 {
		n.events = append([]models.Event(nil), n.events[len(n.events)-100:]...)
	}
}
func (n *Node) persistLocked() error {
	if n.stopped {
		return ErrStopped
	}
	if n.fault != nil {
		return n.fault
	}
	if err := save(n.path, n.disk); err != nil {
		n.fault = fmt.Errorf("storage failed: %w", err)
		n.role, n.leader = "follower", ""
		n.eventLocked("storage_error", n.fault.Error())
	}
	return n.fault
}
func (n *Node) stepDownLocked(term uint64, leader string) error {
	changed := term > n.disk.Term
	if changed {
		n.disk.Term, n.disk.VotedFor = term, ""
		n.forceElection = false
	}
	if n.role != "follower" {
		n.eventLocked("follower", leader)
		// An overwritten index must never satisfy an old leader's client waiter.
		n.pending = make(map[uint64]chan models.Result)
	}
	n.role, n.leader, n.transferring = "follower", leader, false
	n.resetLocked()
	if changed {
		return n.persistLocked()
	}
	return n.fault
}

func (n *Node) run() {
	defer close(n.done)
	tick := time.NewTicker(n.cfg.Heartbeat)
	defer tick.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-tick.C:
			n.mu.Lock()
			if n.fault != nil || n.stopped {
				n.mu.Unlock()
				continue
			}
			if n.role == "leader" {
				// A partitioned leader must eventually stop accepting work.
				acks := 1
				for _, p := range n.peers {
					if time.Since(p.LastAck) < n.cfg.ElectionMax {
						acks++
					}
				}
				if time.Since(n.leaderSince) > n.cfg.ElectionMax && acks < n.majority() {
					n.eventLocked("quorum_lost", "stepping down")
					_ = n.stepDownLocked(n.disk.Term, "")
				}
			}
			campaign := n.role != "leader" && (n.forceElection || time.Now().After(n.deadline))
			leader := n.role == "leader"
			n.mu.Unlock()
			if campaign {
				n.campaign()
			}
			if leader {
				n.replicate()
			}
		}
	}
}

func (n *Node) campaign() {
	n.mu.Lock()
	if n.stopped || n.fault != nil || n.role == "leader" || (!n.forceElection && time.Now().Before(n.deadline)) {
		n.mu.Unlock()
		return
	}
	n.forceElection = false
	n.role, n.leader, n.transferring = "candidate", "", false
	n.disk.Term++
	n.disk.VotedFor = n.cfg.ID
	n.resetLocked()
	if n.persistLocked() != nil {
		n.mu.Unlock()
		return
	}
	term := n.disk.Term
	req := &pb.VoteRequest{Term: term, CandidateId: n.cfg.ID, LastLogIndex: n.lastLocked(), LastLogTerm: n.termLocked(n.lastLocked())}
	votes := 1
	n.eventLocked("election", fmt.Sprint(term))
	if votes >= n.majority() {
		n.becomeLeaderLocked()
	}
	n.mu.Unlock()
	for id := range n.cfg.Peers {
		if id == n.cfg.ID {
			continue
		}
		n.workers.Add(1)
		go func(id string) {
			defer n.workers.Done()
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
			defer cancel()
			r, err := n.transport.RequestVote(ctx, id, req)
			n.mu.Lock()
			defer n.mu.Unlock()
			if err != nil || r == nil || n.fault != nil || n.stopped {
				return
			}
			if r.Term > n.disk.Term {
				_ = n.stepDownLocked(r.Term, "")
				return
			}
			if n.role != "candidate" || n.disk.Term != term || r.Term != term {
				return
			}
			if r.VoteGranted {
				votes++
				if votes >= n.majority() {
					n.becomeLeaderLocked()
				}
			}
		}(id)
	}
}

func (n *Node) becomeLeaderLocked() {
	n.role, n.leader = "leader", n.cfg.ID
	n.leaderSince = time.Now()
	n.peers = make(map[string]models.PeerStatus)
	for id := range n.cfg.Peers {
		n.next[id], n.match[id] = n.lastLocked()+1, 0
	}
	// A current-term no-op commits entries inherited from earlier leaders.
	n.disk.Log = append(n.disk.Log, &pb.LogEntry{Index: n.lastLocked() + 1, Term: n.disk.Term})
	if n.persistLocked() != nil {
		return
	}
	n.eventLocked("leader", fmt.Sprint(n.disk.Term))
	n.advanceLocked()
}

func (n *Node) RequestVote(ctx context.Context, r *pb.VoteRequest) (*pb.VoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.availableLocked(ctx); err != nil {
		return nil, err
	}
	if r == nil || r.CandidateId == n.cfg.ID || n.cfg.Peers[r.CandidateId] == "" {
		return nil, errors.New("unknown candidate")
	}
	if n.fault != nil {
		return nil, n.fault
	}
	if r.Term > n.disk.Term {
		if err := n.stepDownLocked(r.Term, ""); err != nil {
			return nil, err
		}
	}
	out := &pb.VoteResponse{Term: n.disk.Term}
	last := n.lastLocked()
	upToDate := r.LastLogTerm > n.termLocked(last) || (r.LastLogTerm == n.termLocked(last) && r.LastLogIndex >= last)
	if r.Term == n.disk.Term && upToDate && (n.disk.VotedFor == "" || n.disk.VotedFor == r.CandidateId) {
		n.disk.VotedFor = r.CandidateId
		if err := n.persistLocked(); err != nil {
			return nil, err
		}
		n.resetLocked()
		out.VoteGranted = true
	}
	return out, nil
}

func validateEntry(e *pb.LogEntry) error {
	if e == nil {
		return errors.New("nil log entry")
	}
	if len(e.Command) == 0 {
		return nil
	}
	var c models.Command
	if err := json.Unmarshal(e.Command, &c); err != nil {
		return err
	}
	return c.Validate()
}

func (n *Node) AppendEntries(ctx context.Context, r *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.availableLocked(ctx); err != nil {
		return nil, err
	}
	if r == nil || r.LeaderId == n.cfg.ID || n.cfg.Peers[r.LeaderId] == "" {
		return nil, errors.New("unknown leader")
	}
	if n.fault != nil {
		return nil, n.fault
	}
	out := &pb.AppendEntriesResponse{Term: n.disk.Term, Healthy: n.healthy}
	if r.Term < n.disk.Term {
		return out, nil
	}
	if err := n.stepDownLocked(r.Term, r.LeaderId); err != nil {
		return nil, err
	}
	out.Term = n.disk.Term
	if r.PrevLogIndex > n.lastLocked() || n.termLocked(r.PrevLogIndex) != r.PrevLogTerm {
		return out, nil
	}
	previous := r.PrevLogTerm
	for i, e := range r.Entries {
		if err := validateEntry(e); err != nil {
			return nil, err
		}
		if e.Index != r.PrevLogIndex+uint64(i)+1 || e.Term == 0 || e.Term < previous || e.Term > r.Term {
			return nil, errors.New("invalid entry index/term")
		}
		previous = e.Term
	}
	changed := false
	for _, e := range r.Entries {
		if e.Index <= n.lastLocked() && n.termLocked(e.Index) != e.Term {
			if e.Index <= n.disk.Commit {
				return nil, errors.New("cannot overwrite committed log")
			}
			n.disk.Log = n.disk.Log[:e.Index-1]
			changed = true
		}
		if e.Index > n.lastLocked() {
			n.disk.Log = append(n.disk.Log, &pb.LogEntry{Term: e.Term, Index: e.Index, Command: append([]byte(nil), e.Command...)})
			changed = true
		}
	}
	// Only commit through the prefix verified by THIS request, not a divergent suffix.
	verified := r.PrevLogIndex + uint64(len(r.Entries))
	commit := min(r.LeaderCommit, verified)
	if commit > n.disk.Commit {
		n.disk.Commit = commit
		changed = true
	}
	if changed {
		if err := n.persistLocked(); err != nil {
			return nil, err
		}
		n.applyLocked()
	}
	out.Success = true
	return out, nil
}

func (n *Node) replicate() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.role != "leader" || n.fault != nil {
		return
	}
	for id := range n.cfg.Peers {
		if id == n.cfg.ID || n.busy[id] {
			continue
		}
		next := n.next[id]
		end := min(n.lastLocked()+1, next+16)
		entries := append([]*pb.LogEntry(nil), n.disk.Log[next-1:end-1]...)
		req := &pb.AppendEntriesRequest{Term: n.disk.Term, LeaderId: n.cfg.ID, PrevLogIndex: next - 1, PrevLogTerm: n.termLocked(next - 1), Entries: entries, LeaderCommit: n.disk.Commit}
		n.busy[id] = true
		n.workers.Add(1)
		go func(id string, req *pb.AppendEntriesRequest) {
			defer n.workers.Done()
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
			defer cancel()
			start := time.Now()
			r, err := n.transport.AppendEntries(ctx, id, req)
			n.mu.Lock()
			defer n.mu.Unlock()
			n.busy[id] = false
			if err != nil || r == nil || n.fault != nil || n.stopped {
				return
			}
			if r.Term > n.disk.Term {
				_ = n.stepDownLocked(r.Term, "")
				return
			}
			if n.role != "leader" || req.Term != n.disk.Term || r.Term != n.disk.Term {
				return
			}
			if !r.Success {
				if n.next[id] > 1 {
					n.next[id]--
				}
				return
			}
			matched := req.PrevLogIndex + uint64(len(req.Entries))
			n.match[id], n.next[id] = matched, matched+1
			n.peers[id] = models.PeerStatus{MatchIndex: matched, Healthy: r.Healthy, LastAck: time.Now(), RTTMillis: float64(time.Since(start)) / float64(time.Millisecond)}
			n.advanceLocked()
		}(id, req)
	}
}

func (n *Node) advanceLocked() {
	for index := n.lastLocked(); index > n.disk.Commit; index-- {
		if n.termLocked(index) != n.disk.Term {
			continue
		}
		votes := 1
		for id, m := range n.match {
			if id != n.cfg.ID && m >= index {
				votes++
			}
		}
		if votes >= n.majority() {
			n.disk.Commit = index
			if n.persistLocked() == nil {
				n.applyLocked()
			}
			return
		}
	}
}

func (n *Node) applyLocked() {
	for n.applied < n.disk.Commit {
		n.applied++
		e := n.disk.Log[n.applied-1]
		if len(e.Command) == 0 {
			continue
		}
		var c models.Command
		_ = json.Unmarshal(e.Command, &c) // Validated before appending/loading.
		if c.Op == "set" {
			n.kv[c.Key] = c.Value
		} else if c.Op == "delete" {
			delete(n.kv, c.Key)
		}
		value, found := n.kv[c.Key]
		if ch := n.pending[n.applied]; ch != nil {
			ch <- models.Result{Index: n.applied, Value: value, Found: found}
			delete(n.pending, n.applied)
		}
	}
}

// Reads are replicated barriers too: an isolated/stale leader cannot serve a
// successful read without a majority. A timeout does NOT imply non-commit.
func (n *Node) Submit(ctx context.Context, c models.Command) (models.Result, error) {
	if err := c.Validate(); err != nil {
		return models.Result{}, err
	}
	b, _ := json.Marshal(c)
	n.mu.Lock()
	if err := n.availableLocked(ctx); err != nil {
		n.mu.Unlock()
		return models.Result{}, err
	}
	if n.fault != nil {
		err := n.fault
		n.mu.Unlock()
		return models.Result{}, err
	}
	if n.role != "leader" {
		n.mu.Unlock()
		return models.Result{}, ErrNotLeader
	}
	if n.transferring {
		n.mu.Unlock()
		return models.Result{}, ErrTransfer
	}
	index, term := n.lastLocked()+1, n.disk.Term
	ch := make(chan models.Result, 1)
	n.pending[index] = ch
	n.disk.Log = append(n.disk.Log, &pb.LogEntry{Index: index, Term: term, Command: b})
	err := n.persistLocked()
	if err == nil {
		n.advanceLocked()
	}
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		if n.pending[index] == ch {
			delete(n.pending, index)
		}
		n.mu.Unlock()
	}()
	if err != nil {
		return models.Result{}, err
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case r := <-ch:
			return r, nil
		case <-ctx.Done():
			return models.Result{}, ctx.Err()
		case <-n.ctx.Done():
			return models.Result{}, ErrStopped
		case <-tick.C:
			n.mu.Lock()
			changed := n.role != "leader" || n.disk.Term != term
			fault := n.fault
			n.mu.Unlock()
			if fault != nil {
				return models.Result{}, fault
			}
			if changed {
				return models.Result{}, ErrNotLeader
			}
		}
	}
}

// TransferLeadership is a TimeoutNow-like trigger, never an assignment of role.
func (n *Node) TransferLeadership(ctx context.Context, r *pb.TransferRequest) (*pb.TransferResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.availableLocked(ctx); err != nil {
		return nil, err
	}
	out := &pb.TransferResponse{}
	if n.fault != nil {
		return nil, n.fault
	}
	if r == nil || !n.healthy || n.role != "follower" || r.Term != n.disk.Term || r.CurrentLeaderId != n.leader || n.cfg.Peers[r.CurrentLeaderId] == "" || r.TargetFollowerId != n.cfg.ID {
		return out, nil
	}
	if n.lastLocked() != r.LastLogIndex || n.termLocked(n.lastLocked()) != r.LastLogTerm {
		return out, nil
	}
	n.deadline = time.Time{}
	n.forceElection = true
	n.eventLocked("transfer_received", r.CurrentLeaderId)
	out.Accepted = true
	return out, nil
}

// Transfer waits for a confirmed new leader. It freezes proposals while the
// target catches up. Failure unfreezes writes if this node is still leader.
func (n *Node) Transfer(ctx context.Context, target string) error {
	n.mu.Lock()
	if err := n.availableLocked(ctx); err != nil {
		n.mu.Unlock()
		return err
	}
	if n.role != "leader" || n.fault != nil {
		n.mu.Unlock()
		return ErrNotLeader
	}
	if n.transferring {
		n.mu.Unlock()
		return ErrTransfer
	}
	if target == n.cfg.ID || (target != "" && n.cfg.Peers[target] == "") {
		n.mu.Unlock()
		return errors.New("target must be a follower")
	}
	term := n.disk.Term
	n.transferring = true
	n.eventLocked("transfer_started", target)
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		if n.disk.Term == term {
			n.transferring = false
		}
		n.mu.Unlock()
	}()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	sent := false
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-n.ctx.Done():
			return ErrStopped
		case <-tick.C:
			n.mu.Lock()
			if n.stopped {
				n.mu.Unlock()
				return ErrStopped
			}
			if n.fault != nil {
				err := n.fault
				n.mu.Unlock()
				return err
			}
			if n.disk.Term > term && n.leader != "" && n.leader != n.cfg.ID {
				n.eventLocked("transfer_completed", n.leader)
				n.mu.Unlock()
				return nil
			}
			if n.role != "leader" {
				n.mu.Unlock()
				continue
			}
			if n.disk.Term != term {
				n.mu.Unlock()
				return ErrNotLeader
			}
			chosen := ""
			best := time.Duration(1<<63 - 1)
			for id, p := range n.peers {
				if (target == "" || target == id) && p.Healthy && time.Since(p.LastAck) < n.cfg.ElectionMin && n.match[id] == n.lastLocked() {
					age := time.Since(p.LastAck)
					if age < best {
						best = age
						chosen = id
					}
				}
			}
			req := &pb.TransferRequest{Term: term, CurrentLeaderId: n.cfg.ID, TargetFollowerId: chosen, LastLogIndex: n.lastLocked(), LastLogTerm: n.termLocked(n.lastLocked())}
			n.mu.Unlock()
			if chosen == "" || sent {
				continue
			}
			call, cancel := context.WithTimeout(ctx, n.cfg.RPCTimeout)
			r, err := n.transport.TransferLeadership(call, chosen, req)
			cancel()
			if err == nil && r != nil && r.Accepted {
				sent = true
			}
		}
	}
}

func (n *Node) SetHealthy(healthy bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if n.healthy != healthy {
		n.eventLocked("health", fmt.Sprint(healthy))
	}
	n.healthy = healthy
}

func (n *Node) Status() models.Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	peers := make(map[string]models.PeerStatus)
	for id := range n.cfg.Peers {
		if id != n.cfg.ID {
			peers[id] = n.peers[id]
		}
	}
	s := models.Status{ID: n.cfg.ID, Role: n.role, Term: n.disk.Term, LeaderID: n.leader, CommitIndex: n.disk.Commit, LastApplied: n.applied, LogLength: n.lastLocked(), Healthy: !n.stopped && n.healthy && n.fault == nil, Transferring: n.transferring, Peers: peers, Events: append([]models.Event{}, n.events...)}
	if n.fault != nil {
		s.StorageError = n.fault.Error()
	}
	return s
}
