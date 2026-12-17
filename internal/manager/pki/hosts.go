package pki

import (
	"errors"
	"net"
	"strings"
)

func normalizeCertificateHost(host string) (string, error) {
	invalid := errors.New("node certificate host must be a concrete DNS name or IP without a scheme or port")
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsUnspecified() || ip.IsMulticast() {
			return "", invalid
		}
		return ip.String(), nil
	}
	if len(host) == 0 || len(host) > 253 {
		return "", invalid
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", invalid
		}
		for _, r := range label {
			if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
				return "", invalid
			}
		}
	}
	return host, nil
}
