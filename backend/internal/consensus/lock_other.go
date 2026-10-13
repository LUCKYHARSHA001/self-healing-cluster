//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package consensus

import (
	"errors"
	"os"
)

func lockFile(*os.File) error {
	return errors.New("data-directory locking is not implemented on this platform")
}
