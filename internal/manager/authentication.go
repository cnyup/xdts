package manager

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/auth"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/mesh"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// handleLoginRequest writes only the independent session result produced by authentication.
func (m *Manager) handleLoginRequest(req *runtimev1alpha1.Request) *runtimev1alpha1.Response {
	if req.Method != http.MethodPost {
		return resources.Failure(405, "method not allowed")
	}
	result, err := m.authentication.Login(req.Body, m.state.Snapshot.Users, m.state.UserSecrets, time.Now().UTC())
	if err != nil {
		if errors.Is(err, auth.ErrInvalidRequest) {
			return resources.Failure(400, "invalid login request")
		}
		return resources.Failure(401, "invalid credentials")
	}
	if m.state.Sessions == nil {
		m.state.Sessions = make(map[string]statemodel.UserSession)
	}
	m.state.Sessions[auth.TokenHash(result.Token)] = result.Session
	return &runtimev1alpha1.Response{Status: 200, Body: []byte(result.Token)}
}

func (m *Manager) authenticatedUser(req *runtimev1alpha1.Request) (*corev1alpha1.User, bool) {
	return auth.Authenticate(req.SessionId, m.state.Snapshot.Users, m.state.Sessions, time.Now())
}

func (m *Manager) dispatchRequest(req *runtimev1alpha1.Request, expected *uint64) (*runtimev1alpha1.Response, bool) {
	req = iproto.CloneMessage(req)
	if req.ApiVersion != "" || req.Action != "" {
		return m.dispatchAPIRequest(req, expected)
	}
	if req.Resource == "matrices" || strings.HasPrefix(req.Resource, "matrices/") || req.Resource == "canals" || strings.HasPrefix(req.Resource, "canals/") || req.Resource == "pipelines/switch-selector" || req.Resource == "coordination" || strings.HasPrefix(req.Resource, "coordination/") || req.Resource == "system/recover" || strings.HasPrefix(req.Resource, "system/recover/") {
		return resources.Failure(404, "resource not found"), false
	}
	if req.Resource == "_publication" {
		response, mutated := m.handlePublicationResult(req)
		if !m.usesAtomicState() {
			m.queuePublications()
		}
		return response, mutated
	}
	if req.Resource == "_dispatch" {
		return m.handlePublicationClaimRequest(req)
	}
	if req.Resource == "_notify_claim" {
		return m.handleNotificationClaim(req)
	}
	if req.Resource == "_notify_done" {
		return m.handleNotificationResult(req)
	}
	if req.Resource == "wire" {
		return m.handleWireReport(req.Body)
	}
	if req.Resource == "_node_reports" {
		return m.handleNodeReports(req.Body)
	}
	if req.Resource == "_p2p_auth" {
		return m.handlePeerAuthentication(req.Body), false
	}
	if req.Resource == "_p2p_directory" {
		return m.handlePeerDirectory(), false
	}
	if req.Resource == "_p2p_enroll" {
		return m.handleEnrollment(req.Body)
	}
	if req.Resource == "_p2p_renew" {
		return m.handleRenewal(req.Body)
	}
	if req.Resource == "login" {
		response := m.handleLoginRequest(req)
		return response, response.Status == http.StatusOK
	}
	user, ok := m.authenticatedUser(req)
	if !ok {
		return resources.Failure(401, "authentication required"), false
	}
	if req.Resource == "logout" {
		_, persisted := m.state.Sessions[auth.TokenHash(req.SessionId)]
		delete(m.state.Sessions, auth.TokenHash(req.SessionId))
		return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), persisted
	}
	if req.Resource == "session" && req.Method == "GET" {
		return resources.Success(200, user), false
	}
	if !allowed(m.state.Snapshot, user.Role, req) {
		return resources.Failure(http.StatusForbidden, "permission denied"), false
	}
	if req.Resource == "transport" {
		if req.Method != http.MethodPost {
			return resources.Failure(405, "method not allowed"), false
		}
		monitor, ok := m.bus.(interface{ MeshStatus() mesh.Status })
		if !ok {
			return resources.Failure(503, "transport status unavailable"), false
		}
		return resources.Success(200, monitor.MeshStatus()), false
	}
	if req.Resource == "snapshot" && req.Method == "GET" {
		return m.snapshotResponse(req.Body, user.Role), false
	}
	if req.Resource == "nodes/deployment" {
		req.UserId = user.Id
		return m.handleNodeDeployment(req)
	}
	if req.Resource == "nodes/force-delete" {
		req.UserId = user.Id
		return m.handleNodeForceDeletion(req)
	}
	if req.Resource == "nodes/reset-credentials" {
		req.UserId = user.Id
		return m.handleNodeCredentialsReset(req)
	}
	if kind, ok := historyQueryKind(req.Resource); ok {
		return m.handleHistoryQuery(kind, req), false
	}
	if req.Method == "GET" {
		return m.handleReadRequest(req), false
	}
	req.UserId = user.Id
	if req.Resource == "consistency-checks/repair" {
		return m.handleConsistencyRepair(req)
	}
	if req.Resource == "consistency-checks/run" {
		return m.handleConsistencyRun(req)
	}
	// A console draft may have been created for a stopped channel that has since started.
	creatingPipeline := req.Method == http.MethodPost && req.Resource == "pipelines"
	if expected != nil && (req.Method == http.MethodPut || creatingPipeline || req.Resource == "roles" || req.Resource == "nodes/commands") && m.state.Snapshot.Revision != *expected {
		return resources.Failure(http.StatusConflict, "configuration revision conflict"), false
	}
	return m.handleWriteRequest(req)
}
