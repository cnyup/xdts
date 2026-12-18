package server

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Dispatcher submits independent requests to their state owner.
type Dispatcher interface {
	AsyncCall(context.Context, *runtimev1alpha1.Request) (*runtimev1alpha1.Response, error)
}

// Config supplies immutable session settings and close-only lifecycle channels.
type Config struct {
	SessionTTL     time.Duration
	Ready, Done    <-chan struct{}
	CheckOwnership func(context.Context) error
}

type handler struct {
	liveView   atomic.Pointer[liveSnapshot]
	listeners  chan struct{}
	config     Config
	dispatcher Dispatcher
	logins     *loginGuard
}

func (s *handler) writeHTTPResponse(w http.ResponseWriter, response *runtimev1alpha1.Response) {
	w.WriteHeader(int(response.Status))
	_, _ = w.Write(response.Body)
}

// New builds the HTTP adapter around the consumer-defined dispatcher.
func New(config Config, dispatcher Dispatcher) http.Handler {
	return newHandler(config, dispatcher, newLoginGuard(time.Now))
}

func newHandler(config Config, dispatcher Dispatcher, logins *loginGuard) http.Handler {
	s := &handler{listeners: make(chan struct{}, 64), config: config, dispatcher: dispatcher, logins: logins}
	mux := http.NewServeMux()
	readiness := func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-config.Done:
			http.Error(w, "stopped", http.StatusServiceUnavailable)
		default:
			select {
			case <-config.Ready:
				if config.CheckOwnership != nil && config.CheckOwnership(context.Background()) != nil {
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			default:
				http.Error(w, "starting", http.StatusServiceUnavailable)
			}
		}
	}
	mux.HandleFunc("GET /api/events", s.events)
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("GET /healthz", readiness)
	mux.HandleFunc("GET /readyz", readiness)
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) { s.serveAPIRequest(w, r, false) })
	mux.HandleFunc("/apis", s.handleVersionedHTTPRequest)
	mux.HandleFunc("/apis/", s.handleVersionedHTTPRequest)
	return mux
}
