package pki

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"time"
)

func (issuer *Issuer) issueManager(dir, endpoint string, pub any) error {
	c, err := issuer.Sign("manager", endpoint, pub, 5*365*24*time.Hour)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".leaf-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.WriteString(c.Certificate)
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return os.Rename(f.Name(), filepath.Join(dir, "manager.crt"))
}

// EnsureManager atomically publishes the initial cluster identity. Never
// regenerate the CA if any part of a previously created identity is missing.
func EnsureManager(dir, endpoint string) error {
	host, err := ValidateEndpoint(endpoint)
	if err != nil {
		return err
	}
	if _, err = os.Lstat(dir); err == nil {
		return checkManager(dir, endpoint, host)
	} else if !os.IsNotExist(err) {
		return err
	}
	parent := filepath.Dir(dir)
	if err = os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(parent, ".identity-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return err
	}
	now := time.Now()
	ca := &x509.Certificate{Subject: pkix.Name{CommonName: "XDTS cluster"}, SerialNumber: serial.Add(serial, big.NewInt(1)), NotBefore: now.Add(-5 * time.Minute), NotAfter: now.AddDate(20, 0, 0), BasicConstraintsValid: true, IsCA: true, MaxPathLenZero: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, priv)
	if err != nil {
		return err
	}
	if err = writeKey(tmp, "ca.key", priv); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(tmp, "ca.crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		return err
	}
	issuer, err := Open(filepath.Join(tmp, "ca.crt"), filepath.Join(tmp, "ca.key"))
	if err != nil {
		return err
	}
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	if err = writeKey(tmp, "manager.key", key); err != nil {
		return err
	}
	if err = issuer.issueManager(tmp, endpoint, public); err != nil {
		return err
	}
	if err = os.Rename(tmp, dir); err != nil {
		if _, e := os.Stat(dir); e != nil {
			return err
		}
	}
	return checkManager(dir, endpoint, host)
}

func writeKey(dir, name string, key ed25519.PrivateKey) error {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600)
}

func checkManager(dir, endpoint, host string) error {
	issuer, err := Open(filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key"))
	if err != nil {
		return err
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "manager.crt"), filepath.Join(dir, "manager.key"))
	if err != nil {
		return errors.New("incomplete manager identity, restore the original identity directory")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.CheckSignatureFrom(issuer.certificate) != nil {
		return errors.New("invalid manager identity")
	}
	if time.Until(leaf.NotAfter) < 30*24*time.Hour || leaf.VerifyHostname(host) != nil {
		return issuer.issueManager(dir, endpoint, leaf.PublicKey)
	}
	return nil
}
