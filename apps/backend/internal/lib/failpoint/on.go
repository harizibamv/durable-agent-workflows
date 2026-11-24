//go:build failpoint

// Package failpoint kills or pauses the process at a chosen point. It does nothing unless built with the failpoint tag.
package failpoint

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Enabled reports whether this build contains kill points.
const Enabled = true

type settings struct {
	killAt   int64         // FAILPOINT_KILL_AT: the number of the hit to die at
	killOn   string        // FAILPOINT_KILL_ON: die when the name contains this
	pauseOn  string        // FAILPOINT_PAUSE_ON: pause once when the name contains this
	pauseFor time.Duration // FAILPOINT_PAUSE_FOR
	log      string        // FAILPOINT_LOG: a file that records where the process died or paused
}

//nolint:gochecknoglobals // process-wide by nature
var (
	hits   atomic.Int64
	paused atomic.Bool
	gate   sync.RWMutex
	config = sync.OnceValue(func() settings {
		s := settings{
			killOn: os.Getenv("FAILPOINT_KILL_ON"), pauseOn: os.Getenv("FAILPOINT_PAUSE_ON"), log: os.Getenv("FAILPOINT_LOG"),
		}
		s.killAt, _ = strconv.ParseInt(os.Getenv("FAILPOINT_KILL_AT"), 10, 64)
		s.pauseFor, _ = time.ParseDuration(os.Getenv("FAILPOINT_PAUSE_FOR"))
		return s
	})
)

// Hit is called at every journal write and external call. It may end the process without cleanup.
func Hit(name string) {
	Gate()
	s := config()
	n := hits.Add(1)
	if s.pauseOn != "" && strings.Contains(name, s.pauseOn) && paused.CompareAndSwap(false, true) {
		gate.Lock()
		record(s.log, "pause "+name)
		time.Sleep(s.pauseFor)
		gate.Unlock()
	}
	if (s.killAt == 0 || n != s.killAt) && (s.killOn == "" || !strings.Contains(name, s.killOn)) {
		return
	}
	record(s.log, "kill "+name)
	if os.Getpid() == 1 {
		os.Exit(137) // a container's first process cannot kill itself; this also skips all cleanup
	}
	p, _ := os.FindProcess(os.Getpid())
	_ = p.Kill()
	time.Sleep(time.Minute) // the kill is asynchronous on some systems; run nothing more
}

// Gate blocks while the process is paused. Heartbeats call it, so that a paused process stops them too.
func Gate() {
	gate.RLock()
	defer gate.RUnlock()
}

func record(path, line string) {
	if path == "" {
		return
	}
	if f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600); err == nil { //nolint:gosec // set by the test
		_, _ = fmt.Fprintln(f, line)
		_ = f.Close()
	}
}
