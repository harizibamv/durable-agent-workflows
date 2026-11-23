//go:build failpoint

// Package failpoint kills the process at a chosen point. It does nothing unless built with the failpoint tag.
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

var (
	hits    atomic.Int64
	once    sync.Once
	killAt  int64
	killOn  string
	logPath string
)

func load() {
	killAt, _ = strconv.ParseInt(os.Getenv("FAILPOINT_KILL_AT"), 10, 64)
	killOn = os.Getenv("FAILPOINT_KILL_ON")
	logPath = os.Getenv("FAILPOINT_LOG")
}

// Hit is called at every journal write and external call. The process is killed without cleanup when this is hit number
// FAILPOINT_KILL_AT, or when the name contains FAILPOINT_KILL_ON.
func Hit(name string) {
	once.Do(load)
	n := hits.Add(1)
	if (killAt == 0 || n != killAt) && (killOn == "" || !strings.Contains(name, killOn)) {
		return
	}
	if logPath != "" {
		if f, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600); err == nil {
			_, _ = fmt.Fprintln(f, name)
			_ = f.Close()
		}
	}
	p, _ := os.FindProcess(os.Getpid())
	_ = p.Kill()
	time.Sleep(time.Minute) // the kill is asynchronous on some systems; run nothing more
}
