package node

import (
	"context"
	"errors"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/transport"
)

type localTopologyClient struct {
	bus transport.TopologyBus
}

// resumeTopology repairs only the node inbox while normal subscriptions and
// checkpoint leases own declarations for their respective queues. Pipeline
// data queues are declared by their target consumers when they subscribe.
func (n *runtimeOwner) resumeTopology(ctx context.Context) {
	if n.transition != nil || n.topologyInFlight || !n.topologyCheckedAt.IsZero() && time.Since(n.topologyCheckedAt) < 15*time.Second {
		return
	}
	spec := transport.QueueSpec{Name: "node." + n.config.GetId(), Keys: []string{iproto.NodeRoute(n.config.GetId(), "#"), "control.#"}}
	n.topologyInFlight = true
	n.topologyCheckedAt = time.Now().UTC()
	n.wg.Go(func() {
		bounded, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if local, ok := n.bus.(transport.TopologyBus); ok {
			client := localTopologyClient{bus: local}
			// The normal subscriptions remain authoritative; this periodic repair
			// is best-effort and will be retried on the next heartbeat.
			_ = client.repairInbox(bounded, spec)
		}
		n.submit(ctx, requestMessage{kind: "topology-result"})
	})
}

func (t localTopologyClient) repairInbox(ctx context.Context, spec transport.QueueSpec) error {
	inspect := func() (transport.QueueHealth, error) {
		health, err := t.bus.InspectTopology(ctx, []transport.QueueSpec{spec})
		if err != nil {
			return transport.QueueHealth{}, err
		}
		if len(health) != 1 {
			return transport.QueueHealth{}, errors.New("local topology returned an unexpected queue sample")
		}
		return health[0], nil
	}
	health, err := inspect()
	if err != nil {
		return err
	}
	if health.Exists && health.Error != "" {
		return errors.New("local queue inspection failed")
	}
	if health.Exists {
		return nil
	}
	if err := t.bus.RestoreTopology(ctx, []transport.QueueSpec{spec}); err != nil {
		return err
	}
	health, err = inspect()
	if err != nil {
		return err
	}
	if !health.Exists || health.Error != "" {
		return errors.New("local queue is missing after restoration")
	}
	return nil
}
