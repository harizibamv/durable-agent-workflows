//go:build !failpoint

// Package failpoint kills the process at a chosen point. It does nothing unless built with the failpoint tag.
package failpoint

// Enabled reports whether this build contains kill points.
const Enabled = false

// Hit does nothing in normal builds.
func Hit(string) {}

// Gate does nothing in normal builds.
func Gate() {}
