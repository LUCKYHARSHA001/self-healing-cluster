package consensus

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	pb "self-healing-cluster/backend/proto"
)

type diskState struct {
	ID       string            `json:"id"`
	Peers    map[string]string `json:"peers"`
	Term     uint64            `json:"term"`
	VotedFor string            `json:"voted_for"`
	Log      []*pb.LogEntry    `json:"log"`
	Commit   uint64            `json:"commit"`
}

func load(path string) (diskState, error) {
	var s diskState
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	if err = json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("invalid persisted state: %w", err)
	}
	if s.ID == "" || s.Commit > uint64(len(s.Log)) {
		return s, errors.New("invalid persisted identity/commit index")
	}
	var previous uint64
	for i, e := range s.Log {
		if e == nil || e.Index != uint64(i+1) || e.Term == 0 || e.Term < previous || e.Term > s.Term {
			return s, errors.New("invalid persisted log")
		}
		previous = e.Term
	}
	return s, nil
}

// Replace a complete state image only after flushing it. A write failure makes
// the node fail closed; it must never acknowledge an unpersisted vote or entry.
func save(path string, s diskState) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".state-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}
