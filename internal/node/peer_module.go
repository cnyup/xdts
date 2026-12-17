package node

import (
	"context"
	"errors"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

type peerModule struct {
	config     *corev1alpha1.NodeBootstrap
	bus        transport.Bus
	control    *runtimeOwner
	supervisor *supervisor
}

func (p *peerModule) subscribe(ctx context.Context) error {
	return p.bus.Subscribe(ctx, "node."+p.config.GetId(), []string{iproto.NodeRoute(p.config.GetId(), "#"), "control.#"}, p.deliver)
}

// deliver handles one delivery of the node's control queue, and accepts it once what it committed
// is durable, see acceptedDurably.
func (p *peerModule) deliver(ctx context.Context, body []byte) error {
	return acceptedDurably(ctx, p.control.store, p.handle(ctx, body))
}

// handle handles one delivery of the node's control queue. A delivery that is
// malformed, or fails the checks that depend on nothing but its own bytes, is
// marked permanent: it is rejected once and the queue goes on, rather than being
// retried for ever in front of every delivery behind it.
func (p *peerModule) handle(ctx context.Context, body []byte) error {
	envelope, err := runtimev1alpha1.DecodeEnvelope(body)
	if err != nil {
		return transport.Permanent(err)
	}
	if envelope.Kind == runtimev1alpha1.KindConfig {
		return p.control.submit(ctx, requestMessage{kind: "message", envelope: envelope}).err
	}
	if envelope.Kind == runtimev1alpha1.KindCommand {
		if envelope.NodeId != p.config.GetId() || !envelope.Verify(p.config.GetMessageKey()) {
			return transport.Permanent(errors.New("invalid manager command authentication"))
		}
		command := new(runtimev1alpha1.Command)
		if err := envelope.DecodePayload(command); err != nil {
			return transport.Permanent(err)
		}
		if command.PipelineId != envelope.PipelineId {
			return transport.Permanent(errors.New("command pipeline identity mismatch"))
		}
		if inspectionCommand(command.Action) {
			return p.control.submit(ctx, requestMessage{kind: "message", envelope: envelope}).err
		}
	}
	if envelope.PipelineId == "" {
		return transport.Permanent(errors.New("pipeline message identity is required"))
	}
	err = p.supervisor.route(ctx, envelope)
	if errors.Is(err, transport.ErrUnroutable) && envelope.Kind == runtimev1alpha1.KindControl {
		return p.control.submit(ctx, requestMessage{kind: "defer-control", envelope: envelope}).err
	}
	return err
}

func newPeerModule(cfg *corev1alpha1.NodeBootstrap, bus transport.Bus, control *runtimeOwner, supervisor *supervisor) *peerModule {
	return &peerModule{config: cfg.DeepCopy(), bus: bus, control: control, supervisor: supervisor}
}
