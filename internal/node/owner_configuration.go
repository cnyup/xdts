package node

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/transport"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// installConfiguration runs in the owner, or before that owner's event loop starts.
//
// A revision that is already installed, and the archive of a revision that is
// already recorded, never change. A configuration that disagrees with either, or
// whose archive is numbered out of range, fails on every delivery: the failure is
// permanent, so the node's control queue is not held up behind it.
func (n *runtimeOwner) installConfiguration(cfg *runtimev1alpha1.RuntimeConfig) error {
	if err := n.validateRuntimeConfiguration(cfg); err != nil {
		return err
	}
	if cfg.Revision < n.state.Config.Revision {
		return errors.New("pipeline configuration would move backwards")
	}
	if cfg.Revision == n.state.Config.Revision {
		current, next := n.state.Config.DeepCopy(), cfg.DeepCopy()
		current.History = nil
		next.History = nil
		if !proto.Equal(current, next) {
			return transport.Permanent(errors.New("configuration revision was modified"))
		}
		return nil
	}
	if err := n.checkHistory(cfg); err != nil {
		return err
	}
	old := n.state.Config.DeepCopy()
	old.History = nil
	n.recordHistory(old, cfg.History)
	n.state.Config = cfg.DeepCopy()
	n.state.Config.History = nil
	if n.pipelineID != "" {
		n.resetEpochs(old, n.state.Config)
	}
	return n.save()
}

func (n *runtimeOwner) acceptsRevision(id string, revision uint64) bool {
	if revision == n.state.Config.Revision {
		return true
	}
	if revision == 0 {
		return false
	}
	old, exists := n.pipeline(id, revision)
	if !exists {
		return false
	}
	current, exists := n.pipeline(id, 0)
	return exists && proto.Equal(old, current)
}

func (n *runtimeOwner) reviseConfiguration(cfg *runtimev1alpha1.RuntimeConfig) error {
	if err := n.installConfiguration(cfg); err != nil {
		return err
	}
	n.replayControls(n.executionContext)
	return nil
}

func (n *runtimeOwner) handlePipelineConfiguration(ctx context.Context, envelope *runtimev1alpha1.Envelope) error {
	if envelope == nil || envelope.Kind != runtimev1alpha1.KindConfig || envelope.NodeId != n.config.GetId() || !envelope.Verify(n.config.GetMessageKey()) {
		return errors.New("invalid pipeline revision authentication")
	}
	cfg := new(runtimev1alpha1.RuntimeConfig)
	if err := envelope.DecodePayload(cfg); err != nil {
		return err
	}
	if cfg.Revision != envelope.Revision || cfg.NodeId != n.config.GetId() {
		return errors.New("configuration identity mismatch")
	}
	if !proto.Equal(&runtimev1alpha1.RuntimeConfig{Pipelines: cfg.Pipelines}, &runtimev1alpha1.RuntimeConfig{Pipelines: n.state.Config.Pipelines}) {
		return n.handleEnvelope(ctx, envelope)
	}
	return n.reviseConfiguration(cfg)
}

func (n *runtimeOwner) configurationEnvelope(ctx context.Context, cfg *runtimev1alpha1.RuntimeConfig) (*runtimev1alpha1.Envelope, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	envelope, err := runtimev1alpha1.NewEnvelope(runtimev1alpha1.KindConfig, n.config.GetId(), "", cfg.Revision, cfg)
	if err != nil {
		return nil, err
	}
	if err := envelope.Sign(n.config.GetMessageKey()); err != nil {
		return nil, err
	}
	return envelope, nil
}
