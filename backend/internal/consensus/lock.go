package consensus

import (
	"fmt"
	"os"
	"path/filepath"
)

// Keep this file in place even after releasing ownership. Unlinking a locked
// file would allow another process to lock a different inode at the same path.
func lockDirectory(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, ".raft.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open data-directory lock: %w", err)
	}
	if err = lockFile(f); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("cannot exclusively lock data directory %q (already in use or locking unsupported): %w", dir, err)
	}
	return f, nil
}
