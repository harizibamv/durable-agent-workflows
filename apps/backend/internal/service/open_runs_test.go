package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	check "github.com/stretchr/testify/require"
)

func TestOpenRunsCountsOncePerRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var counts atomic.Int64
		o := &openRuns{tenants: map[string]*openCount{}, count: func(context.Context, string) (int, error) {
			counts.Add(1)
			time.Sleep(time.Second) // virtual time
			return 100, nil
		}}
		burst := func() (highest int64) {
			var wg sync.WaitGroup
			var top atomic.Int64
			for range 50 {
				wg.Go(func() {
					n, err := o.add(t.Context(), "t", time.Now())
					if err != nil {
						t.Error(err)
					}
					for old := top.Load(); int64(n) > old && !top.CompareAndSwap(old, int64(n)); old = top.Load() {
					}
				})
			}
			wg.Wait()
			return top.Load()
		}
		check.EqualValues(t, 150, burst(), "no start is lost")
		check.EqualValues(t, 1, counts.Load(), "the first callers wait for one count")
		time.Sleep(openCountTTL + time.Second)
		burst()
		check.EqualValues(t, 2, counts.Load(), "one caller refreshes, the others use the old value")
	})
}

func TestOpenRunsRecoversFromAFailedCount(t *testing.T) {
	fail := true
	o := &openRuns{tenants: map[string]*openCount{}, count: func(context.Context, string) (int, error) {
		if fail {
			return 0, errors.New("database down")
		}
		return 7, nil
	}}
	_, err := o.add(t.Context(), "t", time.Now())
	check.Error(t, err)
	fail = false
	n, err := o.add(t.Context(), "t", time.Now())
	check.NoError(t, err)
	check.Equal(t, 8, n)
}
