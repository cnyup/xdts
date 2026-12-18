package manager

import (
	"encoding/base64"
	"net/http"
	"testing"
	"time"

	"xdts.io/mysql/internal/manager/auth"
	statemodel "xdts.io/mysql/internal/manager/state"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestConsolePipelineCreateChecksSuppliedRevision(t *testing.T) {
	snapshot := statemodel.NewSnapshot()
	snapshot.Revision = 8
	snapshot.Users = []*corev1alpha1.User{{Id: "admin", Username: "admin", Role: "ADMIN", Enabled: true}}
	token := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	manager := Manager{state: statemodel.State{
		Snapshot: snapshot,
		Sessions: map[string]statemodel.UserSession{
			auth.TokenHash(token): {UserID: "admin", Expires: time.Now().Add(time.Hour)},
		},
	}}
	request := &runtimev1alpha1.Request{
		Method: http.MethodPost, Resource: "pipelines", SessionId: token, Body: []byte(`{`),
	}
	stale, current := uint64(7), uint64(8)
	for _, test := range []struct {
		name     string
		revision *uint64
		status   int32
	}{
		{"stale", &stale, http.StatusConflict},
		{"current reaches body validation", &current, http.StatusBadRequest},
		{"header is optional", nil, http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			response, changed := manager.dispatchRequest(request, test.revision)
			if changed || response.GetStatus() != test.status {
				t.Fatalf("pipeline response status = %d, changed = %t, want %d and false", response.GetStatus(), changed, test.status)
			}
		})
	}
}
