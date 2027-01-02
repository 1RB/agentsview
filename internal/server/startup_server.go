package server

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
)

// StartupServer answers on the serve port before the app is ready. The app then
// replaces its handler, so open connections and requests on their way stay with
// the one server.
type StartupServer struct {
	http    *http.Server
	handler atomic.Pointer[http.Handler]
	stopped chan struct{}
	err     error
}

// StartServing answers on ln with handler until ServeStarted installs the app.
// Close it if the app never starts.
func StartServing(ctx context.Context, ln net.Listener, handler http.Handler) *StartupServer {
	started := &StartupServer{stopped: make(chan struct{})}
	started.handler.Store(&handler)
	started.http = newHTTPServer(ctx, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(*started.handler.Load()).ServeHTTP(w, r)
	}), defaultHTTPReadTimeout)
	started.http.Addr = ln.Addr().String()
	go func() {
		defer close(started.stopped)
		started.err = started.http.Serve(ln)
	}()
	return started
}

// Close stops the server and releases its port.
func (started *StartupServer) Close() error { return started.http.Close() }

// ServeStarted installs s on a server that StartServing began, and returns when
// that server stops.
func (s *Server) ServeStarted(started *StartupServer) error {
	return s.serve(started.http, func() error {
		handler := s.Handler()
		started.handler.Store(&handler)
		<-started.stopped
		return started.err
	})
}
