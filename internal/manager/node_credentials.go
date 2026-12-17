package manager

import (
	"log/slog"
	"net/http"

	"xdts.io/mysql/internal/manager/resources"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// handleNodeCredentialsReset revokes a node's credentials. Peers learn of revocation through
// directory updates. The node must enroll again with a fresh deployment package.
func (m *Manager) handleNodeCredentialsReset(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	if req.Method != http.MethodPost {
		return resources.Failure(http.StatusMethodNotAllowed, "method not allowed"), false
	}
	if req.Id == "" {
		return resources.Failure(http.StatusNotFound, "resource not found"), false
	}
	if err := resources.EmptyActionBody(req.Body); err != nil {
		return resources.Failure(http.StatusBadRequest, err.Error()), false
	}
	var node *corev1alpha1.Node
	for _, candidate := range m.state.Snapshot.Nodes {
		if candidate.Id == req.Id {
			node = candidate
			break
		}
	}
	if node == nil {
		return resources.Failure(http.StatusNotFound, "node not found"), false
	}
	m.retireNodeCertificate(node.Id)
	m.addManagementAudit(req, resetCredentialsAuditAction)
	slog.Info("node credentials reset", slog.String("node_id", node.Id))
	return resources.Success(http.StatusOK, &apiv1alpha1.OperationResult{Ok: true}), true
}
