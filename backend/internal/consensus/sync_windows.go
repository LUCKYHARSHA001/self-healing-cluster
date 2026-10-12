package consensus

// Go does not expose a portable directory fsync on Windows. File contents are
// flushed, but power-loss durability of the rename is not guaranteed here.
func syncDirectory(string) error { return nil }
