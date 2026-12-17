package p2p

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"os"
	"sync"
)

// tlsFileStamps tracks content changes to the CA bundle, certificate and key. Unreadable
// files have a zero digest.
type tlsFileStamps [3][sha256.Size]byte

// tlsFileStamps reads the files of the TLS material for what they hold now.
func (c Config) tlsFileStamps() tlsFileStamps {
	var stamps tlsFileStamps
	for i, path := range []string{c.CAFile, c.CertFile, c.KeyFile} {
		if data, err := os.ReadFile(path); err == nil {
			stamps[i] = sha256.Sum256(data)
		}
	}
	return stamps
}

// tlsMaterial holds an immutable snapshot of the peer's TLS configuration and file digests.
type tlsMaterial struct {
	// config is the configuration of both roles of the peer, see Config.loadTLS.
	config *tls.Config
	// authorities are the certificates of the file of authorities, which config trusts.
	authorities []*x509.Certificate
	// files is what the files held when they were read.
	files tlsFileStamps
	// source is the configuration that the material was loaded from, so that it is loaded again
	// from the same files and for the same address.
	source Config
}

// localTLS is the TLS material that a peer presents and verifies with. A renewal replaces the
// material as a whole, so a connection starts with one configuration and not a mixture of two,
// and what needs the certificate of the peer or the authorities that it trusts asks for the
// current one.
type localTLS struct {
	lock       sync.RWMutex
	material   *tlsMaterial
	generation uint64
}

// current is the material in use. It is not changed, so it may be used without the lock.
func (l *localTLS) current() *tlsMaterial {
	l.lock.RLock()
	defer l.lock.RUnlock()
	return l.material
}

// snapshot is the configuration to start a connection with, and which generation of the
// material it is. The configuration is not changed after it is made, so a connection that is in
// the middle of its handshake when the material is replaced is not affected.
func (l *localTLS) snapshot() (*tls.Config, uint64) {
	l.lock.RLock()
	defer l.lock.RUnlock()
	return l.material.config, l.generation
}

// config is the configuration to start a connection with.
func (l *localTLS) config() *tls.Config {
	config, _ := l.snapshot()
	return config
}

// leaf is the certificate that the peer presents.
func (l *localTLS) leaf() *x509.Certificate {
	return l.config().Certificates[0].Leaf
}

// trusts verifies an established connection against the current trust roots and certificate
// usage after a reload. The handshake and certificate pin establish peer identity.
func (l *localTLS) trusts(state tls.ConnectionState, usage x509.ExtKeyUsage) bool {
	if len(state.PeerCertificates) == 0 {
		return false
	}
	config := l.config()
	roots := config.ClientCAs
	if usage == x509.ExtKeyUsageServerAuth {
		roots = config.RootCAs
	}
	intermediates := x509.NewCertPool()
	for _, certificate := range state.PeerCertificates[1:] {
		intermediates.AddCert(certificate)
	}
	_, err := state.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{usage}})
	return err == nil
}

// currentGeneration says which generation of the material is in use: it is the one that a
// connection was made with, or not.
func (l *localTLS) currentGeneration() uint64 {
	_, generation := l.snapshot()
	return generation
}

// replace puts material in use. The connections that were made with the material before are not
// used again once they are done with what they are doing, see rpcClient.
func (l *localTLS) replace(material *tlsMaterial) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.material = material
	l.generation++
}

// parseAuthorities are the certificates of a file of authorities. What is not a certificate in
// it is left out: the file was checked when it was loaded.
func parseAuthorities(data []byte) []*x509.Certificate {
	var authorities []*x509.Certificate
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			return authorities
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		if certificate, err := x509.ParseCertificate(block.Bytes); err == nil {
			authorities = append(authorities, certificate)
		}
	}
}

func newLocalTLS(material *tlsMaterial) *localTLS {
	return &localTLS{material: material}
}
