package manager

import (
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/validation"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (m *Manager) hasUnacknowledgedConfiguration(nodeID string, revision uint64) bool {
	for _, pending := range m.state.Outbox {
		if pending.NodeID == nodeID && pending.Kind == runtimev1alpha1.KindConfig && pending.Revision > revision {
			return true
		}
	}
	return false
}

// canReduceParallelismForRecovery checks whether reducing parallelism can unblock a stopped pipeline.
//
// A retained source window can prevent the stopped configuration from being
// acknowledged. Only reducing that same pipeline to serial replay may bypass
// the drain gate; all position, ownership and configuration changes still wait.
func (m *Manager) canReduceParallelismForRecovery(before, after *corev1alpha1.Pipeline) bool {
	after = iproto.CloneMessage(after)
	if before.Parameters.Parallelism <= 1 || after.Parameters.Parallelism != 1 {
		return false
	}
	// Omitted defaults would change more than parallelism when the write path
	// fills them after its drain checks.
	parameters := iproto.CloneMessage(after.Parameters)
	if parameters.SelectorMode == "" || parameters.BatchSize == 0 || parameters.LoadBatchSize == 0 || parameters.PollIntervalMs == 0 || parameters.RetryLimit == 0 || parameters.ConflictPolicy == "" {
		return false
	}
	after.Parameters.Parallelism = before.Parameters.Parallelism
	if !proto.Equal(before, after) || !slices.ContainsFunc(m.state.Snapshot.Channels, func(channel *corev1alpha1.Channel) bool {
		return channel.Id == before.ChannelId && (channel.Status == "STOP" || channel.Status == "PAUSE")
	}) {
		return false
	}
	for _, command := range m.state.Snapshot.Commands {
		if !isActiveCommand(command.Status) || !(holdsPipeline(command.Action) || command.Action == "reset-position" || command.Action == "delete-position" || command.Action == "restart") {
			continue
		}
		if command.PipelineId == before.Id || command.PipelineId == "" && validation.NodeOwnsPipelineStage(before, command.NodeId, "PIPELINE") {
			return false
		}
	}
	return true
}

// ensureNoHoldingCommand settles that no command that takes the pipeline over is active on it.
func (m *Manager) ensureNoHoldingCommand(pipeline *corev1alpha1.Pipeline) error {
	for _, command := range m.state.Snapshot.Commands {
		if command.PipelineId == pipeline.Id && isActiveCommand(command.Status) && holdsPipeline(command.Action) {
			return errFullSyncConflict
		}
	}
	return nil
}

// ensureNoPendingSourceCommand settles that none of the commands that move the source of the pipeline, or restart
// it, is waiting to be done.
func (m *Manager) ensureNoPendingSourceCommand(pipeline *corev1alpha1.Pipeline) error {
	for _, command := range m.state.Snapshot.Commands {
		if command.PipelineId == pipeline.Id && isActiveCommand(command.Status) && (holdsPipeline(command.Action) || command.Action == "reset-position" || command.Action == "delete-position" || command.Action == "restart") {
			return errors.New("wait for pending source commands before changing source position")
		}
	}
	return nil
}

// channelStarted reports whether the channel of the pipeline is started.
func (m *Manager) channelStarted(pipeline *corev1alpha1.Pipeline) bool {
	return slices.ContainsFunc(m.state.Snapshot.Channels, func(channel *corev1alpha1.Channel) bool {
		return channel.Id == pipeline.ChannelId && channel.Status == "START"
	})
}

func (m *Manager) ensurePipelineStopped(pipeline *corev1alpha1.Pipeline) error {
	s := iproto.CloneMessage(m.state.Snapshot)
	if err := m.ensureNoHoldingCommand(pipeline); err != nil {
		return err
	}
	if m.channelStarted(pipeline) {
		return errors.New("pause or stop affected channel before changing source position")
	}
	revision, configured := m.latestPipelineConfigurationRevision(pipeline.Id)
	for _, nodeID := range append(append(append([]string{}, pipeline.SelectNodes...), pipeline.ExtractNodes...), pipeline.LoadNodes...) {
		for _, node := range s.Nodes {
			if node.Id == nodeID && (!configured || node.ConfigRevision < revision) {
				return errors.New("wait for every affected node to acknowledge stopped configuration")
			}
		}
		for _, status := range s.Statuses {
			if status.NodeId == nodeID && status.PipelineId == pipeline.Id && (status.Status == "RUNNING" || status.Status == "STARTING") {
				return errors.New("wait for affected node tasks to stop")
			}
		}
	}
	return m.ensureNoPendingSourceCommand(pipeline)
}
