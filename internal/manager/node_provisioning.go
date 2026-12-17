package manager

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/knadh/koanf/parsers/yaml"

	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/manager/resources"
	"xdts.io/mysql/internal/mesh"
	"xdts.io/mysql/internal/transport/p2p"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// NodeProvisioning supplies immutable signing and discovery dependencies.
type NodeProvisioning struct {
	Issuer   *pki.Issuer // Cluster CA signer, retained only by Manager.
	Managers string      // Manager endpoint placed in independently generated node configurations.
}

type nodeCertificateIdentity struct {
	deviceID    string
	encoded     string // Immutable credential value used to detect refreshes and rollbacks.
	fingerprint string // SHA-256 digest of the public TLS key.
}

func (m *Manager) issuedCertificateFingerprint(id string) string {
	encoded := m.state.NodeCertificates[id]
	if cached, ok := m.nodeCertificateCache[id]; ok && cached.encoded == encoded {
		return cached.fingerprint
	}
	credentials, err := pki.DecodeIssued(encoded)
	if err != nil {
		return ""
	}
	if m.nodeCertificateCache == nil {
		m.nodeCertificateCache = make(map[string]nodeCertificateIdentity)
	}
	fingerprint := credentials.Fingerprint()
	block, _ := pem.Decode([]byte(credentials.Certificate))
	if block == nil {
		return ""
	}
	m.nodeCertificateCache[id] = nodeCertificateIdentity{deviceID: mesh.DeviceID(block.Bytes), encoded: encoded, fingerprint: fingerprint}
	return fingerprint
}

// validateStoredNodeCredentials checks node tokens and public certificates before serving requests.
func (m *Manager) validateStoredNodeCredentials() error {
	if len(m.state.NodeSecrets) != len(m.state.Snapshot.Nodes) {
		return errors.New("manager storage node credentials are incomplete")
	}
	nodes := make(map[string]*corev1alpha1.Node, len(m.state.Snapshot.Nodes))
	for _, node := range m.state.Snapshot.Nodes {
		nodes[node.Id] = node
		token, err := base64.RawURLEncoding.DecodeString(m.state.NodeSecrets[node.Id])
		if err != nil || len(token) != 32 {
			return errors.New("manager storage contains an invalid issued node token")
		}
	}
	for id, encoded := range m.state.NodeCertificates {
		node := nodes[id]
		if node == nil {
			return errors.New("manager storage holds a certificate for a node that does not exist")
		}
		credentials, err := pki.DecodeIssued(encoded)
		if err != nil || credentials.ValidateIdentity(node.Id, node.Advertise) != nil {
			return errors.New("manager storage contains an invalid issued node certificate")
		}
	}
	for id, encoded := range m.state.NodeEnrollments {
		if nodes[id] == nil || !validEnrollmentRecord(encoded) {
			return errors.New("manager storage contains an invalid node enrollment")
		}
	}
	return nil
}

// prepareNodeCredentials validates the address against CA policy during a node edit. Changing
// a certified address revokes the certificate and outstanding enrollment token, requiring a
// fresh deployment.
func (m *Manager) prepareNodeCredentials(node, previous *corev1alpha1.Node) error {
	if node.Listen == "" {
		node.Listen = p2p.DefaultDeviceListen
	}
	if node.Advertise == "" {
		address, err := p2p.DeviceEndpoint(node.Id, node.Listen)
		if err != nil {
			return err
		}
		node.Advertise = address
	}
	if _, err := pki.ValidateEndpoint(node.Advertise); err != nil {
		return err
	}
	if len(node.Advertise) > 512 || len(node.Listen) > 512 {
		return errors.New("node address exceeds size limit")
	}
	if err := pki.ValidateListen(node.Listen); err != nil {
		return err
	}
	if m.nodeProvisioning.Issuer == nil {
		return errors.New("node certificate issuer is unavailable")
	}
	sameCertificate := previous != nil && previous.Advertise == node.Advertise
	if sameCertificate && previous.Listen == node.Listen {
		return nil
	}
	if previous != nil {
		if previous.Status == "ONLINE" {
			return errors.New("node must be offline before changing its addresses")
		}
		for _, pipeline := range m.state.Snapshot.Pipelines {
			if containsNode(pipeline, node.Id) {
				if err := m.ensureOwnershipEditStopped(pipeline); err != nil {
					return err
				}
			}
		}
		if sameCertificate {
			return nil
		}
	}
	if err := m.nodeProvisioning.Issuer.CheckPolicy(node.Id, node.Advertise); err != nil {
		return err
	}
	if previous != nil {
		m.retireNodeCertificate(node.Id)
		return nil
	}
	token, err := pki.NewToken()
	if err != nil {
		return err
	}
	m.state.NodeSecrets[node.Id] = token
	return nil
}

// handleNodeDeployment issues a package for an unenrolled node. Its single-use token replaces
// any previous token and expires after 24 hours. The node generates its own private key.
func (m *Manager) handleNodeDeployment(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	if req.Method != http.MethodPost || req.Id == "" {
		return resources.Failure(405, "deployment download requires a node identity and POST"), false
	}
	if err := resources.EmptyActionBody(req.Body); err != nil {
		return resources.Failure(400, err.Error()), false
	}
	var node *corev1alpha1.Node
	for _, candidate := range m.state.Snapshot.Nodes {
		if candidate.Id == req.Id {
			node = candidate
			break
		}
	}
	if node == nil {
		return resources.Failure(404, "node not found"), false
	}
	if m.nodeProvisioning.Issuer == nil || m.state.NodeSecrets[node.Id] == "" {
		return resources.Failure(409, "node deployment credentials are unavailable"), false
	}
	if m.state.NodeCertificates[node.Id] != "" {
		return resources.Failure(409, "node already holds credentials; reset them before generating a deployment package"), false
	}
	token, expires, err := m.mintEnrollmentToken(node.Id, time.Now())
	if err != nil {
		return resources.Failure(500, "generate node enrollment token failed"), false
	}
	network := map[string]any{"managers": m.nodeProvisioning.Managers}
	if node.Listen != p2p.DefaultDeviceListen {
		network["listen"] = node.Listen
	}
	if auto, err := p2p.DeviceEndpoint(node.Id, node.Listen); err != nil || node.Advertise != auto {
		network["advertise"] = node.Advertise
	}
	document := map[string]any{
		"apiVersion": corev1alpha1.APIVersion, "kind": corev1alpha1.KindNodeConfiguration,
		"spec": map[string]any{
			"p2p":  network,
			"node": map[string]any{"id": node.Id, "name": node.Name, "enrollmentToken": token, "storage": map[string]any{"path": "data/" + node.Id + "/runtime.db"}},
		},
	}
	configuration, err := yaml.Parser().Marshal(document)
	if err != nil {
		return resources.Failure(500, "encode node deployment configuration failed"), false
	}
	var output bytes.Buffer
	compressed := gzip.NewWriter(&output)
	archive := tar.NewWriter(compressed)
	if err := archive.WriteHeader(&tar.Header{Name: "pki/", Mode: 0700, Typeflag: tar.TypeDir}); err != nil {
		return resources.Failure(500, "create node deployment directory failed"), false
	}
	entries := []struct {
		name, body string
		mode       int64
	}{
		{"node.yaml", string(configuration), 0600},
		{"pki/ca.crt", m.nodeProvisioning.Issuer.Bundle(), 0644},
		{"README.txt", "在部署目录中运行 ./xdts node\n专用中继请改用 ./xdts relay，每台设备使用独立部署包。请勿将中继加入同步管道。\n身份自动生成、保存和续期，无需手工配置证书。请备份本机 pki/ 目录，勿复制到其他设备。\nnode.yaml 含 24 小时内有效的一次性配对令牌，请妥善保管。\n", 0644},
	}
	for _, entry := range entries {
		if err := archive.WriteHeader(&tar.Header{Name: entry.name, Mode: entry.mode, Size: int64(len(entry.body))}); err != nil {
			return resources.Failure(500, "create node deployment archive failed"), false
		}
		if _, err := archive.Write([]byte(entry.body)); err != nil {
			return resources.Failure(500, "create node deployment archive failed"), false
		}
	}
	if archive.Close() != nil || compressed.Close() != nil {
		return resources.Failure(500, "finish node deployment archive failed"), false
	}
	m.addManagementAudit(req, "download-node-deployment")
	slog.Info("node enrollment token minted", slog.String("node_id", node.Id), slog.Time("expires_at", expires.UTC()))
	return &runtimev1alpha1.Response{Status: http.StatusOK, Body: output.Bytes()}, true
}

func containsNode(p *corev1alpha1.Pipeline, id string) bool {
	for _, nodes := range [][]string{p.SelectNodes, p.ExtractNodes, p.LoadNodes} {
		for _, node := range nodes {
			if node == id {
				return true
			}
		}
	}
	return false
}
