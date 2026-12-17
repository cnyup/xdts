package manager

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/manager/resources"
	"xdts.io/mysql/internal/transport/p2p"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// enrollmentTokenTTL is how long a token that lets a node ask for its first certificate lasts.
	enrollmentTokenTTL      = 24 * time.Hour
	nodeCertificateLifetime = 90 * 24 * time.Hour
	// enrollAuditAction is what the audit log records for a node that was given its first
	// certificate. It has no user: the node enrolled with a token, which was minted by one, and that
	// is in the log at the download of the deployment.
	enrollAuditAction = "enroll-node"
	// resetCredentialsAuditAction is what the audit log records for the credentials of a node that
	// were reset.
	resetCredentialsAuditAction = "reset-node-credentials"
)

// enrollmentRecord identifies the latest enrollment token and the key that used it. The raw
// token is never persisted here.
type enrollmentRecord struct {
	// Nonce is the nonce of the token that is current. A token that was minted before it carries
	// another, and is refused.
	Nonce string `json:"nonce"`
	// ExpiresAt is when the token ends, in seconds since the Unix epoch.
	ExpiresAt int64 `json:"expires_at"`
	// UsedAt is when the token was used, and is zero for one that was not. A token is used once.
	UsedAt int64 `json:"used_at,omitempty"`
	// Fingerprint is the public key that the certificate was issued to when the token was used.
	Fingerprint string `json:"fingerprint,omitempty"`
}

func (m *Manager) enrollmentRecord(id string) (enrollmentRecord, bool) {
	encoded, ok := m.state.NodeEnrollments[id]
	if !ok {
		return enrollmentRecord{}, false
	}
	var record enrollmentRecord
	if json.Unmarshal([]byte(encoded), &record) != nil || record.Nonce == "" {
		return enrollmentRecord{}, false
	}
	return record, true
}

func (m *Manager) storeEnrollmentRecord(id string, record enrollmentRecord) error {
	encoded, err := json.Marshal(record)
	if err != nil {
		return errors.New("encode node enrollment failed")
	}
	if m.state.NodeEnrollments == nil {
		m.state.NodeEnrollments = make(map[string]string)
	}
	m.state.NodeEnrollments[id] = string(encoded)
	return nil
}

// mintEnrollmentToken makes the token that lets a node that has no certificate ask for one, and
// records it as the current token of the node: the token before it, if there was one, is not
// accepted any more.
func (m *Manager) mintEnrollmentToken(id string, now time.Time) (string, time.Time, error) {
	if m.nodeProvisioning.Issuer == nil {
		return "", time.Time{}, errors.New("node certificate issuer is unavailable")
	}
	token, minted, err := m.nodeProvisioning.Issuer.MintEnrollmentToken(id, now.Add(enrollmentTokenTTL))
	if err != nil {
		return "", time.Time{}, err
	}
	if err := m.storeEnrollmentRecord(id, enrollmentRecord{Nonce: minted.Nonce, ExpiresAt: minted.Expires.Unix()}); err != nil {
		return "", time.Time{}, err
	}
	return token, minted.Expires, nil
}

// retireNodeCertificate takes away what the node authenticates with: its certificate, which the
// Manager and the peers stop accepting with the next view they take in, and the token that would
// have let it ask for another. The node enrolls again, with a token that is minted for it.
func (m *Manager) retireNodeCertificate(id string) {
	delete(m.state.NodeCertificates, id)
	delete(m.state.NodeEnrollments, id)
	delete(m.nodeCertificateCache, id)
}

// pruneNodeEnrollments removes expired invitations and tokens without a matching node or certificate.
func (m *Manager) pruneNodeEnrollments(now time.Time) int {
	removed := 0
	for id := range m.state.NodeEnrollments {
		record, ok := m.enrollmentRecord(id)
		exists := slices.ContainsFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == id })
		ended := ok && record.UsedAt == 0 && record.ExpiresAt <= now.Unix()
		if !exists || ended || ok && record.UsedAt != 0 && m.state.NodeCertificates[id] == "" {
			delete(m.state.NodeEnrollments, id)
			removed++
		}
	}
	return removed
}

// enrollerOf checks token authenticity locally and routes state changes to the manager
// owner.
type enrollerOf struct{ m *Manager }

var _ p2p.Enroller = enrollerOf{}

// Verify checks a node enrollment token before processing the certificate request.
func (e enrollerOf) Verify(nodeID, token string) error {
	if e.m.nodeProvisioning.Issuer == nil {
		return p2p.ErrUnauthorized
	}
	if _, err := e.m.nodeProvisioning.Issuer.VerifyEnrollmentToken(nodeID, token, time.Now()); err != nil {
		return p2p.ErrUnauthorized
	}
	return nil
}

// Enroll forwards a certificate request to the Manager owner.
func (e enrollerOf) Enroll(ctx context.Context, request p2p.EnrollmentRequest) (p2p.Grant, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return p2p.Grant{}, p2p.ErrInvalidRequest
	}
	return e.m.askForGrant(ctx, "_p2p_enroll", body)
}

// Renew requests a new certificate for the authenticated node.
func (e enrollerOf) Renew(ctx context.Context, nodeID string, csr []byte) (p2p.Grant, error) {
	body, err := json.Marshal(p2p.EnrollmentRequest{NodeID: nodeID, CSR: csr})
	if err != nil {
		return p2p.Grant{}, p2p.ErrInvalidRequest
	}
	return e.m.askForGrant(ctx, "_p2p_renew", body)
}

// askForGrant has the owner decide an enrollment or a renewal, and says what came of it in the
// terms of the transport.
func (m *Manager) askForGrant(ctx context.Context, resource string, body []byte) (p2p.Grant, error) {
	select {
	case <-m.ready:
	default:
		return p2p.Grant{}, errors.New("manager is not ready")
	}
	response, err := m.AsyncCall(ctx, &runtimev1alpha1.Request{Resource: resource, Method: http.MethodPost, Body: body})
	if err != nil {
		return p2p.Grant{}, err
	}
	switch response.Status {
	case http.StatusOK:
		var grant p2p.Grant
		if json.Unmarshal(response.Body, &grant) != nil {
			return p2p.Grant{}, errors.New("invalid certificate grant")
		}
		return grant, nil
	case http.StatusUnauthorized:
		return p2p.Grant{}, p2p.ErrUnauthorized
	case http.StatusBadRequest:
		return p2p.Grant{}, p2p.ErrInvalidRequest
	default:
		return p2p.Grant{}, errors.New("certificate issuance unavailable")
	}
}

// grantFor builds a response from the stored certificate, optionally including the node
// message key.
func (m *Manager) grantFor(id string, withSecret bool) (p2p.Grant, error) {
	credentials, err := pki.DecodeIssued(m.state.NodeCertificates[id])
	if err != nil {
		return p2p.Grant{}, err
	}
	notAfter, err := pki.NotAfter(m.state.NodeCertificates[id])
	if err != nil {
		return p2p.Grant{}, err
	}
	grant := p2p.Grant{Certificate: credentials.Certificate, CA: credentials.CA, NotAfter: notAfter}
	if withSecret {
		grant.Secret = m.state.NodeSecrets[id]
	}
	return grant, nil
}

// handleEnrollment consumes a one-time token and issues the first certificate in one state
// transaction. The registered node supplies the identity and hosts. The request proves
// possession of the corresponding private key.
func (m *Manager) handleEnrollment(body []byte) (*runtimev1alpha1.Response, bool) {
	var request p2p.EnrollmentRequest
	if json.Unmarshal(body, &request) != nil {
		return resources.Failure(http.StatusBadRequest, "invalid enrollment request"), false
	}
	refused := resources.Failure(http.StatusUnauthorized, "enrollment refused")
	issuer := m.nodeProvisioning.Issuer
	if issuer == nil {
		return refused, false
	}
	now := time.Now()
	verified, err := issuer.VerifyEnrollmentToken(request.NodeID, request.Token, now)
	if err != nil {
		return refused, false
	}
	index := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == request.NodeID })
	if index < 0 {
		return refused, false
	}
	node := m.state.Snapshot.Nodes[index]
	record, ok := m.enrollmentRecord(node.Id)
	if !ok || record.Nonce != verified.Nonce {
		return refused, false
	}
	key, err := pki.ParseRequest(request.CSR)
	if err != nil {
		return resources.Failure(http.StatusBadRequest, "invalid certificate request"), false
	}
	fingerprint, err := pki.KeyFingerprint(key)
	if err != nil {
		return resources.Failure(http.StatusBadRequest, "invalid certificate request"), false
	}
	if record.UsedAt != 0 {
		// A token that was used is good for one thing more: the same request, from the node whose
		// answer was lost. It must be for the key that the certificate was issued to, which the request
		// proves the node holds, so whoever else has the token is no closer to a certificate.
		if current := m.issuedCertificateFingerprint(node.Id); current == "" || current != fingerprint || record.Fingerprint != fingerprint {
			return refused, false
		}
		grant, err := m.grantFor(node.Id, true)
		if err != nil {
			return resources.Failure(http.StatusInternalServerError, "node certificate is unavailable"), false
		}
		return resources.Success(http.StatusOK, grant), false
	}
	if m.state.NodeCertificates[node.Id] != "" {
		return refused, false
	}
	credentials, err := issuer.Sign(node.Id, node.Advertise, key, nodeCertificateLifetime)
	if err != nil {
		slog.Warn("node certificate could not be issued", slog.String("node_id", node.Id), slog.String("reason", err.Error()))
		return resources.Failure(http.StatusConflict, "node certificate could not be issued"), false
	}
	encoded, err := json.Marshal(credentials)
	if err != nil {
		return resources.Failure(http.StatusInternalServerError, "encode node certificate failed"), false
	}
	if m.state.NodeCertificates == nil {
		m.state.NodeCertificates = make(map[string]string)
	}
	m.state.NodeCertificates[node.Id] = string(encoded)
	delete(m.nodeCertificateCache, node.Id)
	record.UsedAt, record.Fingerprint = now.Unix(), fingerprint
	if err := m.storeEnrollmentRecord(node.Id, record); err != nil {
		return resources.Failure(http.StatusInternalServerError, err.Error()), false
	}
	grant, err := m.grantFor(node.Id, true)
	if err != nil {
		return resources.Failure(http.StatusInternalServerError, "node certificate is unavailable"), false
	}
	m.addSystemAudit(enrollAuditAction, "nodes/"+node.Id)
	slog.Info("node enrolled", slog.String("node_id", node.Id), slog.String("remote", request.Remote), slog.String("fingerprint", fingerprint[:16]), slog.Time("not_after", grant.NotAfter.UTC()))
	return resources.Success(http.StatusOK, grant), true
}

// handleRenewal verifies that the authenticated node still owns the requested key. It signs
// for the current registered address and returns the existing certificate if renewal cannot
// extend its lifetime.
func (m *Manager) handleRenewal(body []byte) (*runtimev1alpha1.Response, bool) {
	var request p2p.EnrollmentRequest
	if json.Unmarshal(body, &request) != nil {
		return resources.Failure(http.StatusBadRequest, "invalid renewal request"), false
	}
	refused := resources.Failure(http.StatusUnauthorized, "renewal refused")
	issuer := m.nodeProvisioning.Issuer
	index := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == request.NodeID })
	if issuer == nil || index < 0 {
		return refused, false
	}
	node := m.state.Snapshot.Nodes[index]
	current := m.issuedCertificateFingerprint(node.Id)
	if current == "" {
		return refused, false
	}
	key, err := pki.ParseRequest(request.CSR)
	if err != nil {
		return resources.Failure(http.StatusBadRequest, "invalid certificate request"), false
	}
	if fingerprint, err := pki.KeyFingerprint(key); err != nil || fingerprint != current {
		return refused, false
	}
	previousEnd, err := pki.NotAfter(m.state.NodeCertificates[node.Id])
	if err != nil {
		return resources.Failure(http.StatusInternalServerError, "node certificate is unavailable"), false
	}
	renewed, err := issuer.Sign(node.Id, node.Advertise, key, nodeCertificateLifetime)
	if err != nil {
		slog.Warn("node certificate could not be renewed", slog.String("node_id", node.Id), slog.String("reason", err.Error()))
		return resources.Failure(http.StatusConflict, "node certificate could not be issued"), false
	}
	encoded, err := json.Marshal(renewed)
	if err != nil {
		return resources.Failure(http.StatusInternalServerError, "encode node certificate failed"), false
	}
	end, err := pki.NotAfter(string(encoded))
	if err != nil {
		return resources.Failure(http.StatusInternalServerError, "encode node certificate failed"), false
	}
	if !end.After(previousEnd) {
		grant, err := m.grantFor(node.Id, false)
		if err != nil {
			return resources.Failure(http.StatusInternalServerError, "node certificate is unavailable"), false
		}
		return resources.Success(http.StatusOK, grant), false
	}
	m.state.NodeCertificates[node.Id] = string(encoded)
	delete(m.nodeCertificateCache, node.Id)
	grant, err := m.grantFor(node.Id, false)
	if err != nil {
		return resources.Failure(http.StatusInternalServerError, "node certificate is unavailable"), false
	}
	slog.Info("node certificate renewed", slog.String("node_id", node.Id), slog.Time("previous_not_after", previousEnd.UTC()), slog.Time("not_after", end.UTC()))
	return resources.Success(http.StatusOK, grant), true
}

// addSystemAudit records something that the Manager did on the strength of a node and not of a
// user, so the record has no user.
func (m *Manager) addSystemAudit(action, resource string) {
	m.state.Snapshot.Audit = boundedAppend(m.state.Snapshot.Audit, &telemetryv1alpha1.AuditRecord{Id: metav1.NewID(), Action: action, Resource: resource, At: metav1.Timestamp(time.Now().UTC())}, 1000)
}

// validEnrollmentRecord validates a persisted enrollment record.
func validEnrollmentRecord(encoded string) bool {
	var record enrollmentRecord
	return json.Unmarshal([]byte(encoded), &record) == nil && record.Nonce != ""
}
