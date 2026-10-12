package models

import (
	"errors"
	"time"
)

// Membership is static: every node must receive the same complete peer map.
type Config struct {
	ID          string
	Peers       map[string]string
	DataDir     string
	Heartbeat   time.Duration
	ElectionMin time.Duration
	ElectionMax time.Duration
	RPCTimeout  time.Duration
}

func (c *Config) Defaults() {
	if c.Heartbeat == 0 {
		c.Heartbeat = 75 * time.Millisecond
	}
	if c.ElectionMin == 0 {
		c.ElectionMin = 450 * time.Millisecond
	}
	if c.ElectionMax == 0 {
		c.ElectionMax = 900 * time.Millisecond
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = 200 * time.Millisecond
	}
}

func (c Config) Validate() error {
	if c.ID == "" || c.Peers[c.ID] == "" || c.DataDir == "" {
		return errors.New("id, data directory and self in peer map are required")
	}
	for id, addr := range c.Peers {
		if id == "" || addr == "" {
			return errors.New("empty peer id or address")
		}
	}
	if c.Heartbeat <= 0 || c.ElectionMin < 3*c.Heartbeat || c.ElectionMax <= c.ElectionMin || c.RPCTimeout <= 0 {
		return errors.New("invalid timing: election min must be >= 3 heartbeats and max > min")
	}
	return nil
}

type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key,omitempty"`
	Value string `json:"value,omitempty"`
}

func (c Command) Validate() error {
	if c.Op != "set" && c.Op != "get" && c.Op != "delete" {
		return errors.New("op must be set, get or delete")
	}
	if c.Key == "" || len(c.Key) > 1024 || len(c.Value) > 65536 {
		return errors.New("key required; limits: key 1 KiB, value 64 KiB")
	}
	return nil
}

type Result struct {
	Index uint64 `json:"index"`
	Value string `json:"value"`
	Found bool   `json:"found"`
}

type Event struct {
	Time   time.Time `json:"time"`
	Type   string    `json:"type"`
	Detail string    `json:"detail"`
}

type PeerStatus struct {
	MatchIndex uint64    `json:"match_index"`
	Healthy    bool      `json:"healthy"`
	LastAck    time.Time `json:"last_ack"`
	RTTMillis  float64   `json:"rtt_ms"`
}

type Status struct {
	ID           string                `json:"id"`
	Role         string                `json:"role"`
	Term         uint64                `json:"term"`
	LeaderID     string                `json:"leader_id"`
	CommitIndex  uint64                `json:"commit_index"`
	LastApplied  uint64                `json:"last_applied"`
	LogLength    uint64                `json:"log_length"`
	Healthy      bool                  `json:"healthy"`
	Transferring bool                  `json:"transferring"`
	StorageError string                `json:"storage_error,omitempty"`
	Peers        map[string]PeerStatus `json:"peers"`
	Events       []Event               `json:"events"`
}
