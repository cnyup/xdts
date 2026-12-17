package mesh

import (
	"context"
	"encoding/binary"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	announcement = "XDTS1"
	deviceSize   = 52
	packetSize   = len(announcement) + deviceSize + 2
	lanLife      = 2 * time.Minute
)

// Hint is an expiring address candidate, never an authorization.
type Hint struct {
	DeviceID string
	Address  string
	Expires  time.Time
}

// Remember accepts only known devices and never changes a live connection.
func (n *Node) Remember(h Hint) bool {
	host, port, err := net.SplitHostPort(h.Address)
	ip := net.ParseIP(host)
	value, e := strconv.ParseUint(port, 10, 16)
	now := time.Now()
	if err != nil || ip == nil || !ip.IsGlobalUnicast() || e != nil || value == 0 || !now.Before(h.Expires) || h.Expires.After(now.Add(lanLife)) {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	p := n.byDeviceLocked(h.DeviceID)
	if p.ID == "" || n.ctx.Err() != nil || h.Expires.Sub(n.lan[h.DeviceID].Expires) < 15*time.Second {
		return false
	}
	n.lan[h.DeviceID] = h
	if n.links[p.ID] == nil {
		delete(n.retries, p.ID)
		n.signal()
	}
	return true
}

func (n *Node) addresses(p Peer) []string {
	n.mu.Lock()
	hint := n.lan[p.DeviceID]
	n.mu.Unlock()
	var addrs []string
	if time.Now().Before(hint.Expires) {
		addrs = append(addrs, hint.Address)
	}
	host, _, _ := net.SplitHostPort(p.Address)
	if !strings.HasSuffix(host, ".xdts.invalid") {
		addrs = append(addrs, p.Address)
	}
	if p.Observed != "" {
		addrs = append(addrs, p.Observed)
	}
	return addrs
}

func (n *Node) observe(src net.IP, b []byte) (Hint, bool) {
	if len(b) != packetSize || string(b[:len(announcement)]) != announcement {
		return Hint{}, false
	}
	port := binary.BigEndian.Uint16(b[len(b)-2:])
	h := Hint{DeviceID: string(b[len(announcement) : len(b)-2]), Address: net.JoinHostPort(src.String(), strconv.Itoa(int(port))), Expires: time.Now().Add(lanLife)}
	return h, n.Remember(h)
}

// DiscoverLAN advertises just the certificate ID and local TCP port. No
// address supplied in a datagram can redirect a connection to a third host.
func (n *Node) DiscoverLAN(ctx context.Context, listen string, save func(Hint)) {
	host, port, err := net.SplitHostPort(listen)
	v, e := strconv.ParseUint(port, 10, 16)
	if err != nil || e != nil || v == 0 || net.ParseIP(host).IsLoopback() || host == "localhost" {
		return
	}
	group := &net.UDPAddr{IP: net.IPv4(239, 255, 87, 23), Port: 21027}
	listener, err := net.ListenMulticastUDP("udp4", nil, group)
	if err != nil {
		slog.Warn("LAN discovery unavailable", slog.String("error_code", "DISCOVERY_LISTEN"))
		return
	}
	defer listener.Close()
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	send, err := net.DialUDP("udp4", nil, group)
	if err != nil {
		slog.Warn("LAN announcement unavailable", slog.String("error_code", "DISCOVERY_DIAL"))
		return
	}
	defer send.Close()
	var buf [packetSize + 1]byte
	for ctx.Err() == nil {
		if _, err = send.Write(beacon(n.deviceID(), uint16(v))); err != nil {
			slog.Debug("LAN announcement failed", slog.String("error_code", "DISCOVERY_SEND"))
		}
		_ = listener.SetReadDeadline(time.Now().Add(45 * time.Second))
		for ctx.Err() == nil {
			count, src, err := listener.ReadFromUDP(buf[:])
			if err != nil {
				if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
					break
				}
				return
			}
			if h, ok := n.observe(src.IP, buf[:count]); ok && save != nil {
				save(h)
			}
		}
	}
}

func beacon(id string, port uint16) []byte {
	return binary.BigEndian.AppendUint16([]byte(announcement+id), port)
}
