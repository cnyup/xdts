package manager

import (
	"errors"
	"net/http"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/resources"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// forceDeleteAuditAction identifies forced node deletions in the audit log.
const forceDeleteAuditAction = "FORCE_DELETE"

var (
	// errNodeNotAcknowledged is the refusal clients already receive for an
	// ordinary deletion that comes too early. Its wording is part of that contract.
	errNodeNotAcknowledged = errors.New("disable node and wait for empty configuration acknowledgment before deletion")
	// errNodeStillOnline refuses a forced deletion of a node that still reports.
	errNodeStillOnline = errors.New("node is still online; disable it and wait for empty configuration acknowledgment, or force deletion once it is offline")
)

// checkNodeDeletable requires a disabled node to acknowledge its empty configuration. Forced
// deletion waives this requirement only for offline nodes.
func (m *Manager) checkNodeDeletable(node *corev1alpha1.Node, force bool) error {
	if force {
		if node.Status == "ONLINE" {
			return errNodeStillOnline
		}
		return nil
	}
	if node.Enabled || m.hasUnacknowledgedConfiguration(node.Id, node.ConfigRevision) {
		return errNodeNotAcknowledged
	}
	return nil
}

// handleNodeForceDeletion removes an offline node and retires its credentials, queued messages
// and unfinished commands together. An isolated process may still run its last configuration
// until stopped locally.
func (m *Manager) handleNodeForceDeletion(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	if req.Method != http.MethodPost {
		return resources.Failure(http.StatusMethodNotAllowed, "method not allowed"), false
	}
	if req.Id == "" {
		return resources.Failure(http.StatusNotFound, "resource not found"), false
	}
	deletion := iproto.CloneMessage(req)
	deletion.Resource, deletion.Method = "nodes", http.MethodDelete
	return m.applyWrite(deletion, true)
}
