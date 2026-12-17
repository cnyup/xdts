package p2p

import (
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/mesh"
	"xdts.io/mysql/internal/transport"
)

// unavailableError is a failure to reach a peer. Its text is fixed, and it matches
// transport.ErrUnavailable, so a caller that retries can tell it from a failure of
// the request itself.
type unavailableError string

// Error describes why the peer is unavailable.
func (e unavailableError) Error() string { return string(e) }

// Unwrap lets errors.Is(err, transport.ErrUnavailable) recognize the failure.
func (e unavailableError) Unwrap() error { return transport.ErrUnavailable }

// errCoordinatorUnavailable is what a caller sees when no coordinator answered.
var errCoordinatorUnavailable error = unavailableError("P2P coordinator unavailable")

func (b *Bus) managerCall(ctx context.Context, request coordinateRequest) (coordinateResponse, error) {
	request.Session = b.session
	request.Certificate = certificateID(b.client.local.leaf())
	bounded, cancel := context.WithTimeout(ctx, b.config.PublishTimeout)
	defer cancel()
	if b.coordinator != nil {
		local := b.principal
		local.DeviceID = mesh.DeviceID(b.client.local.leaf().Raw)
		return b.coordinator.execute(bounded, local, request)
	}
	body, err := proto.Marshal(request.toWire())
	if err != nil {
		return coordinateResponse{}, err
	}
	auth, err := authenticate(b.config.ID, b.config.Token, body)
	if err != nil {
		return coordinateResponse{}, err
	}
	for _, endpoint := range b.config.Managers {
		attempt, stop := context.WithTimeout(bounded, 3*time.Second)
		out, err := b.client.coordinate(attempt, endpoint, auth, body)
		stop()
		if err == nil {
			return out, nil
		}
		if out.Error != "" && out.Error != "unavailable" {
			return out, err
		}
	}
	if bounded.Err() != nil {
		return coordinateResponse{}, bounded.Err()
	}
	return coordinateResponse{}, errCoordinatorUnavailable
}

func (b *Bus) publish(ctx context.Context, route string, body []byte, lease leaseToken) error {
	if b.ctx.Err() != nil {
		return transport.ErrClosed
	}
	if err := transport.ValidateMessageSize(len(body)); err != nil {
		return err
	}
	if len(body) == 0 {
		return errInvalid
	}
	if !b.principal.Manager && strings.HasPrefix(route, "manager.") {
		return b.queueReport(ctx, route, body)
	}
	bounded, cancel := context.WithTimeout(ctx, b.PublishBudget(len(body)))
	defer cancel()
	if err := b.ensureRegistered(bounded); err != nil {
		return err
	}
	request := coordinateRequest{Action: "resolve", Route: route, Digest: digest(body), Size: int64(len(body)), Lease: lease}
	if strings.HasPrefix(route, "control.") {
		request.Body = body
	}
	response, err := b.call(bounded, request)
	if err != nil {
		return err
	}
	for _, destination := range response.Tickets {
		if err := b.deliverLane(bounded, destination, body); err != nil {
			return err
		}
	}
	return nil
}

func errorCode(err error) string {
	switch {
	case errors.Is(err, transport.ErrLeaseHeld):
		return "lease_held"
	case errors.Is(err, transport.ErrLeaseLost):
		return "lease_lost"
	case errors.Is(err, transport.ErrUnroutable):
		return "unroutable"
	case errors.Is(err, transport.ErrNack):
		return "busy"
	case errors.Is(err, errForbidden):
		return "forbidden"
	case errors.Is(err, errInvalid):
		return "invalid"
	default:
		return "unavailable"
	}
}

func decodeError(code string) error {
	switch code {
	case "lease_held":
		return transport.ErrLeaseHeld
	case "lease_lost":
		return transport.ErrLeaseLost
	case "unroutable":
		return transport.ErrUnroutable
	case "busy":
		return transport.ErrNack
	case "forbidden":
		return errForbidden
	case "invalid":
		return errInvalid
	default:
		return errCoordinatorUnavailable
	}
}
