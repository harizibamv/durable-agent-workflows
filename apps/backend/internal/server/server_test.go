package server

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestShutdownFinishesWorkBeforeClosingStores(t *testing.T) {
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	var mu sync.Mutex
	var order []string
	note := func(s string) { mu.Lock(); defer mu.Unlock(); order = append(order, s) }
	inRequest, finish := make(chan struct{}), make(chan struct{})

	s := New(zerolog.Nop(), 5*time.Second)
	s.OnClose(func() { note("close tracing") })
	s.OnClose(func() { note("close database") })
	s.Work(func(ctx context.Context) error { <-ctx.Done(); <-finish; note("work done"); return nil })
	s.HTTP(&http.Server{Addr: addr, ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(inRequest)
		<-finish
		note("request done")
		_, _ = io.WriteString(w, "ok")
	})})
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- s.Run(ctx) }()

	status := make(chan int, 1)
	go func() {
		for range 200 {
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr, nil)
			res, err := http.DefaultClient.Do(req)
			if err == nil {
				_ = res.Body.Close()
				status <- res.StatusCode
				return
			}
			time.Sleep(10 * time.Millisecond) // the listener is still starting
		}
		status <- 0
	}()
	<-inRequest
	stop()
	close(finish)
	require.NoError(t, <-stopped)
	require.Equal(t, http.StatusOK, <-status)
	require.ElementsMatch(t, []string{"request done", "work done"}, order[:2])
	require.Equal(t, []string{"close database", "close tracing"}, order[2:])
}

func TestAFailedPartStopsTheProcess(t *testing.T) {
	s := New(zerolog.Nop(), time.Second)
	closed := false
	s.OnClose(func() { closed = true })
	s.Work(func(ctx context.Context) error { <-ctx.Done(); return nil })
	s.Work(func(context.Context) error { return errors.New("broken") })
	require.ErrorContains(t, s.Run(t.Context()), "broken")
	require.True(t, closed)
}
