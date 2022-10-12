// Package config provides validation for versioned configuration snapshots.
package config

import (
	"errors"
	"fmt"
)

// ErrStaleVersion indicates that an update is older than the active snapshot.
var ErrStaleVersion = errors.New("configuration version is stale")

// CheckVersion validates a candidate snapshot version against the active one.
func CheckVersion(current, next uint64) error {
	if next == 0 {
		return errors.New("configuration version must be positive")
	}
	if next < current {
		return fmt.Errorf("%w: current %d, received %d", ErrStaleVersion, current, next)
	}
	return nil
}
