package mesh

import (
	"crypto/sha256"
	"encoding/base32"
)

// DeviceALPN exchanges certificate identities before starting yamux.
const DeviceALPN = "dts-yamux"

var deviceEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

func (n *Node) deviceID() string {
	cfg := n.cfg.TLS()
	if len(cfg.Certificates) == 0 || len(cfg.Certificates[0].Certificate) == 0 {
		return ""
	}
	return DeviceID(cfg.Certificates[0].Certificate[0])
}

func (n *Node) byDeviceLocked(id string) Peer {
	if id != "" {
		for _, p := range n.members {
			if p.DeviceID == id {
				return p
			}
		}
	}
	return Peer{}
}

// DeviceID identifies the entire leaf certificate, including its validity period.
func DeviceID(der []byte) string {
	hash := sha256.Sum256(der)
	return deviceEncoding.EncodeToString(hash[:])
}

// ValidDeviceID checks the canonical unpadded SHA-256 encoding.
func ValidDeviceID(id string) bool {
	if len(id) != deviceEncoding.EncodedLen(sha256.Size) {
		return false
	}
	b, err := deviceEncoding.DecodeString(id)
	return err == nil && deviceEncoding.EncodeToString(b) == id
}
