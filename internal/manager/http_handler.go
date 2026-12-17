package manager

import (
	"net/http"

	"xdts.io/mysql/internal/manager/server"
)

// Handler adapts HTTP to owner requests using immutable lifecycle settings.
func (m *Manager) Handler() http.Handler {
	return server.New(server.Config{SessionTTL: m.config.SessionTTLDuration(), Ready: m.ready, Done: m.done, CheckOwnership: m.checkOwnership}, m)
}
