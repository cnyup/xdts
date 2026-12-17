// Package relay pairs authenticated participants and splices opaque sockets.
// Its bounded relay control messages are independent of DTS and yamux.
package relay

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"
)

const (
	ALPN               = "dts-relay"
	SessionByte byte   = 0x9e
	magic       uint32 = 0x9e79bc40
	DeviceSize         = 52
	keySize            = 32
	handshake          = 5 * time.Second
)

const (
	ping uint32 = iota
	pong
	joinRelayRequest
	joinSessionRequest
	responseOK
	connectRequest
	sessionInvitation
	responseNotFound
	responseFull
)

var (
	ErrNotFound = errors.New("relay: destination unavailable")
	ErrFull     = errors.New("relay: capacity exhausted")
	ErrProtocol = errors.New("relay: invalid control frame")
)

// Invitation pairs a peer identity with a single-use session key.
type Invitation struct {
	Peer string
	Key  [keySize]byte
}

// Attach sends a single-use session key before the end-to-end TLS handshake.
func (i Invitation) Attach(c net.Conn) error {
	if err := write(c, joinSessionRequest, i.Key[:]); err != nil {
		return err
	}
	return c.SetWriteDeadline(time.Time{})
}

func write(c net.Conn, kind uint32, data []byte) error {
	_ = c.SetWriteDeadline(time.Now().Add(handshake))
	frame := binary.BigEndian.AppendUint32(nil, magic)
	frame = binary.BigEndian.AppendUint32(frame, kind)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(data)))
	_, err := c.Write(append(frame, data...))
	return err
}

func read(c io.Reader) (uint32, []byte, error) {
	var header [12]byte
	if _, err := io.ReadFull(c, header[:]); err != nil {
		return 0, nil, err
	}
	kind, length := binary.BigEndian.Uint32(header[4:]), binary.BigEndian.Uint32(header[8:])
	if binary.BigEndian.Uint32(header[:]) != magic || length > DeviceSize+keySize {
		return 0, nil, ErrProtocol
	}
	data := make([]byte, length)
	_, err := io.ReadFull(c, data)
	return kind, data, err
}

// Join holds a permanent TLS registration until the connection closes.
func Join(c net.Conn, invite func(Invitation)) error {
	if err := write(c, joinRelayRequest, nil); err != nil {
		return err
	}
	for {
		_ = c.SetReadDeadline(time.Now().Add(time.Minute))
		kind, data, err := read(c)
		if err != nil {
			return err
		}
		switch kind {
		case responseOK:
		case ping:
			if err = write(c, pong, nil); err != nil {
				return err
			}
		case sessionInvitation:
			if len(data) != DeviceSize+keySize {
				return ErrProtocol
			}
			invite(Invitation{Peer: string(data[:DeviceSize]), Key: [keySize]byte(data[DeviceSize:])})
		default:
			return ErrProtocol
		}
	}
}

// Connect uses a temporary authenticated connection to request one session.
func Connect(c net.Conn, target string) (Invitation, error) {
	var dst Invitation
	if len(target) != DeviceSize {
		return dst, ErrProtocol
	}
	if err := write(c, connectRequest, []byte(target)); err != nil {
		return dst, err
	}
	kind, data, err := read(c)
	if err != nil {
		return dst, err
	}
	switch kind {
	case responseNotFound:
		return dst, ErrNotFound
	case responseFull:
		return dst, ErrFull
	case sessionInvitation:
		if len(data) == DeviceSize+keySize && string(data[:DeviceSize]) == target {
			return Invitation{Peer: target, Key: [keySize]byte(data[DeviceSize:])}, nil
		}
	}
	return dst, ErrProtocol
}
