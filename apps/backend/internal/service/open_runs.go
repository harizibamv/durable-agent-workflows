package service

import (
	"context"
	"sync"
	"time"
)

const (
	openCountTTL     = 10 * time.Second
	maxTenantsCached = 10_000
)

// openRuns estimates how many runs each tenant has open. Counting is slow for tenants with many waiting runs, so a count
// is reused for openCountTTL, and only one caller refreshes it while the others continue with the old value.
type openRuns struct {
	count func(ctx context.Context, tenant string) (int, error)

	mu      sync.Mutex
	tenants map[string]*openCount
}

type openCount struct {
	n     int
	at    time.Time
	known bool
	// busy is closed when the refresh in progress ends. It is nil when there is none.
	busy chan struct{}
}

// add records one more run and returns the new estimate.
func (o *openRuns) add(ctx context.Context, tenant string, now time.Time) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for {
		c := o.tenants[tenant]
		if c == nil {
			if len(o.tenants) >= maxTenantsCached {
				clear(o.tenants)
			}
			c = &openCount{}
			o.tenants[tenant] = c
		}
		switch {
		case c.known && (c.busy != nil || now.Sub(c.at) <= openCountTTL):
			c.n++
			return c.n, nil
		case c.busy != nil: // the first count is still running
			busy := c.busy
			o.mu.Unlock()
			var err error
			select {
			case <-busy:
			case <-ctx.Done():
				err = ctx.Err()
			}
			o.mu.Lock()
			if err != nil {
				return 0, err
			}
		default:
			if err := o.refresh(ctx, tenant, c, now); err != nil {
				return 0, err
			}
		}
	}
}

// refresh counts with the lock released, and holds it again when it returns.
func (o *openRuns) refresh(ctx context.Context, tenant string, c *openCount, now time.Time) error {
	c.busy = make(chan struct{})
	o.mu.Unlock()
	n, err := o.count(ctx, tenant)
	o.mu.Lock()
	close(c.busy)
	c.busy = nil
	if err == nil {
		c.n, c.at, c.known = n, now, true
	}
	return err
}
