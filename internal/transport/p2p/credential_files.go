package p2p

import (
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// The files that a Node keeps of its credentials, beside its private key. They are written so that
// a crash at any point leaves a state that the next start finishes or repeats, never one that mixes
// a certificate with another key.
const (
	// nodeTokenFile holds the key that signs the messages of the Node, which the Manager gave it
	// when it enrolled.
	nodeTokenFile = "node.token"
	// enrolledFile holds the digest of the enrollment token that the Node enrolled with, so that a
	// token that was used is not used again by a restart, and a new one is told from it.
	enrolledFile = "enrolled"
	// pendingPrefix and pendingSuffix make the name of the key that was generated for an enrollment
	// and is not the key of the Node yet. The name carries the digest of the token, so that another
	// token is another key.
	pendingPrefix = "node.key."
	pendingSuffix = ".pending"
)

// credentialFiles are the paths of the credentials of one Node.
type credentialFiles struct {
	dir      string
	certFile string
	keyFile  string
}

func (f credentialFiles) tokenPath() string    { return filepath.Join(f.dir, nodeTokenFile) }
func (f credentialFiles) enrolledPath() string { return filepath.Join(f.dir, enrolledFile) }
func (f credentialFiles) pendingPath(mark string) string {
	return filepath.Join(f.dir, pendingPrefix+mark[:16]+pendingSuffix)
}

// pendingKey reads the key that was generated for the enrollment with the token whose mark is
// given, or generates and keeps one. It is flushed, with its directory, before it is returned: the
// request that carries its public key is not made until the key cannot be lost, since a Manager
// that granted a certificate for a key that was lost would grant no other for the token.
func (f credentialFiles) pendingKey(mark string) (crypto.Signer, error) {
	path := f.pendingPath(mark)
	data, err := os.ReadFile(path)
	if err == nil {
		return parseNodeKey(data)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read pending node key failed: %w", err)
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, errors.New("generate node key failed")
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, errors.New("encode node key failed")
	}
	if err := writeFileAtomic(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		return nil, fmt.Errorf("keep pending node key failed: %w", err)
	}
	return key, nil
}

// discardStale removes the keys that were generated for enrollments that did not end in a certificate,
// which a token that was refused or replaced leaves behind: once the Node has its key, nothing asks
// for them again. It is best effort, since a key that is left is only in the way.
func (f credentialFiles) discardStale() {
	entries, err := os.ReadDir(f.dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.Type().IsRegular() && strings.HasPrefix(name, pendingPrefix) && strings.HasSuffix(name, pendingSuffix) {
			_ = os.Remove(filepath.Join(f.dir, name))
		}
	}
}

// parseNodeKey reads a PKCS#8 private key for both new and enrolled nodes.
func parseNodeKey(data []byte) (crypto.Signer, error) {
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, errors.New("invalid node private key")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.New("invalid node private key")
	}
	if key, ok := parsed.(ed25519.PrivateKey); ok && len(key) == ed25519.PrivateKeySize {
		return key, nil
	}
	return nil, errors.New("node private key must be Ed25519")
}

// pairs checks whether a certificate and private key match.
func pairs(certFile, keyFile string) bool {
	_, err := tls.LoadX509KeyPair(certFile, keyFile)
	return err == nil
}

// maxCertificateChain bounds the certificates that a grant carries: the one of the node and the
// intermediates of its chain.
const maxCertificateChain = 4

// parseCertificates reads a PEM file that holds nothing but certificates.
func parseCertificates(data []byte) ([]*x509.Certificate, error) {
	var certificates []*x509.Certificate
	for len(strings.TrimSpace(string(data))) > 0 {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" || len(certificates) >= maxCertificateChain {
			return nil, errors.New("invalid certificate")
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, errors.New("invalid certificate")
		}
		certificates = append(certificates, certificate)
	}
	return certificates, nil
}

func newCredentialFiles(cfg Config) credentialFiles {
	return credentialFiles{dir: filepath.Dir(cfg.KeyFile), certFile: cfg.CertFile, keyFile: cfg.KeyFile}
}

// NodeTokenFile locates the message signing key alongside the device's private key.
func NodeTokenFile(keyFile string) string { return filepath.Join(filepath.Dir(keyFile), nodeTokenFile) }

// readText reads a small text file and trims its ends. A file that is not there is empty.
func readText(path string) (string, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// writeFileAtomic puts data in a file so that a reader, and a crash, sees the old content or the new
// and never part of it: it is written to a file beside the target, flushed, renamed over it, and
// the directory is flushed after.
func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	temp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	name := temp.Name()
	cleanup := func(err error) error {
		_ = temp.Close()
		_ = os.Remove(name)
		return err
	}
	if err := temp.Chmod(mode); err != nil && runtime.GOOS != "windows" {
		return cleanup(err)
	}
	if _, err := temp.Write(data); err != nil {
		return cleanup(err)
	}
	if err := temp.Sync(); err != nil {
		return cleanup(err)
	}
	if err := temp.Close(); err != nil {
		_ = os.Remove(name)
		return err
	}
	if err := os.Rename(name, path); err != nil {
		_ = os.Remove(name)
		return err
	}
	return flushDirectory(dir)
}

// flushDirectory flushes a directory, so that what was renamed in it survives a crash. Where a
// directory cannot be flushed, as on Windows, the rename is all there is.
func flushDirectory(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	return syncDirectory(dir)
}

// renameDurably moves a file and flushes the directory.
func renameDurably(from, to string) error {
	if err := os.Rename(from, to); err != nil {
		return err
	}
	return flushDirectory(filepath.Dir(to))
}
