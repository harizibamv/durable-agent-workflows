// Package server owns the life cycle of a process: start, drain, then close.
package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

// Server runs background work and HTTP listeners. On shutdown it stops intake, waits for work in progress, and only then
// closes the stores that the work depends on.
type Server struct {
	log     zerolog.Logger
	timeout time.Duration
	https   []*http.Server
	workers []func(context.Context) error
	closers []func()
}

func New(log zerolog.Logger, shutdownTimeout time.Duration) *Server {
	return &Server{log: log, timeout: shutdownTimeout}
}

// HTTP adds a listener.
func (s *Server) HTTP(srv *http.Server) { s.https = append(s.https, srv) }

// Work adds a task that runs until its context ends. It must finish its work in progress before it returns.
func (s *Server) Work(fn func(context.Context) error) { s.workers = append(s.workers, fn) }

// OnClose adds a cleanup that runs after all work has stopped. Cleanups run in reverse order.
func (s *Server) OnClose(fn func()) { s.closers = append(s.closers, fn) }

// Run blocks until ctx ends or a part fails.
func (s *Server) Run(ctx context.Context) error {
	defer func() {
		for i := len(s.closers) - 1; i >= 0; i-- {
			s.closers[i]()
		}
		s.log.Info().Msg("stopped")
	}()

	g, ctx := errgroup.WithContext(ctx)
	for _, srv := range s.https {
		g.Go(func() error {
			s.log.Info().Str("addr", srv.Addr).Msg("listening")
			if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("listen on %s: %w", srv.Addr, err)
			}
			return nil
		})
		g.Go(func() error {
			<-ctx.Done()
			drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
			defer cancel()
			return srv.Shutdown(drain)
		})
	}
	for _, work := range s.workers {
		g.Go(func() error { return work(ctx) })
	}
	return g.Wait()
}
