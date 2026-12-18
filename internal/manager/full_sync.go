package manager

import (
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/engine/mapping"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/manager/validation"
	"xdts.io/mysql/internal/topology"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

var errFullSyncConflict = errors.New("wait for the running full sync or key command before changing its pipeline configuration")

// snapshotResumeEnabled negotiates once for the command. Every worker must
// understand the snapshot lineage, including the loader that collects receipts.
func (m *Manager) snapshotResumeEnabled(pipeline *corev1alpha1.Pipeline, revision uint64, bounded bool) bool {
	consistent := pipeline.GetParameters().GetFullsyncMode() == "consistent_snapshot"
	if consistent && !bounded {
		return false
	}
	config := m.configurationAt(pipeline.Id, revision).GetConfig()
	pairs := config.GetPairs()
	if len(pairs) == 0 || slices.ContainsFunc(pairs, func(pair *runtimev1alpha1.PairConfig) bool {
		return pair.GetTarget().GetProperties()[database.AtomicReceiptSchemaProperty] == ""
	}) {
		return false
	}
	usesLua := config.HasLuaMappings()
	for _, id := range pipelineNodes(pipeline) {
		// The selector also runs Extract and must save its Lua output before sending it.
		selector := slices.Contains(pipeline.SelectNodes, id)
		requireLuaResume := usesLua && selector
		if !slices.ContainsFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool {
			capabilities := node.GetSystem().GetCapabilities()
			return node.GetId() == id && slices.Contains(capabilities, runtimev1alpha1.CapabilitySnapshotResume) &&
				(!requireLuaResume || slices.Contains(capabilities, runtimev1alpha1.CapabilitySnapshotResumeLua)) &&
				(!consistent || !selector || slices.Contains(capabilities, runtimev1alpha1.CapabilityConsistentSnapshotResume))
		}) {
			return false
		}
	}
	return true
}

func (m *Manager) appendCommand(command *runtimev1alpha1.Command) {
	commands := m.state.Snapshot.Commands
	if len(commands) >= 1000 {
		index := slices.IndexFunc(commands, func(value *runtimev1alpha1.Command) bool { return !isActiveCommand(value.Status) })
		if index >= 0 {
			commands = slices.Delete(commands, index, index+1)
		}
	}
	m.state.Snapshot.Commands = append(commands, command)
}

// pipelineConfiguration is shared by distribution and full-sync fencing, so
// indirect edits to sources, routing, media and channels use one contract.
func (m *Manager) pipelineConfiguration(pipeline *corev1alpha1.Pipeline) (*runtimev1alpha1.PipelineConfig, error) {
	// Resolve only configuration resources. Observations can dwarf the pipeline.
	s := m.state.Snapshot
	protected, err := topology.Analyze(s.Pipelines)
	if err != nil {
		return nil, err
	}
	pc := &runtimev1alpha1.PipelineConfig{LoopProtected: protected[pipeline.Id], Pipeline: pipeline.DeepCopy(), Pairs: []*runtimev1alpha1.PairConfig{}, Token: m.state.PipelineSecrets[pipeline.Id]}
	if archived := m.configurationAt(pipeline.Id, s.Revision); archived != nil {
		pc.TargetOrdered = archived.GetConfig().GetTargetOrdered()
	} else if !pipeline.CheckpointInitialized && pipeline.GetParameters().GetParallelism() > 1 {
		pc.TargetOrdered, _ = m.targetOrderCapability(pipeline)
	}
	for _, channel := range s.Channels {
		if channel.Id == pipeline.ChannelId {
			pc.Channel = iproto.CloneMessage(channel)
		}
	}
	selected, err := s.ResolveMappings(pipeline)
	if err != nil {
		return nil, err
	}
	rules, err := mapping.ExpandAll(selected)
	if err != nil {
		return nil, err
	}
	for _, pair := range rules {
		materialized, err := s.ResolvePairScript(pair)
		if err != nil {
			return &runtimev1alpha1.PipelineConfig{}, err
		}
		resolved := &runtimev1alpha1.PairConfig{Pair: pair.DeepCopy(), Script: materialized}
		resolved.Pair.Description = ""
		for _, source := range s.Sources {
			if source.Id == pipeline.SourceId {
				resolved.Source = iproto.CloneMessage(source)
			}
			if source.Id == pipeline.TargetId {
				resolved.Target = iproto.CloneMessage(source)
			}
		}
		pc.Pairs = append(pc.Pairs, resolved)
	}
	return pc, nil
}

// pipelineConfigurationRevision finds the earliest consecutive revision matching the current pipeline.
func (m *Manager) pipelineConfigurationRevision(pipeline *corev1alpha1.Pipeline) (uint64, bool) {
	current, err := m.pipelineConfiguration(pipeline)
	if err != nil {
		return 0, false
	}
	return m.findConfigurationRevision(current)
}

// latestPipelineConfigurationRevision finds the last distributed revision for a position change.
func (m *Manager) latestPipelineConfigurationRevision(pipelineID string) (uint64, bool) {
	var latest *runtimev1alpha1.PipelineConfigRevision
	for _, version := range m.state.Configurations {
		if version.Config.Pipeline.Id == pipelineID && (latest == nil || version.Revision > latest.Revision) {
			latest = version
		}
	}
	if latest == nil || latest.Config.Channel == nil || !slices.Contains([]string{"STOP", "PAUSE"}, latest.Config.Channel.Status) {
		return 0, false
	}
	// Use the distributed configuration, since callers may already hold an
	// unpublished edit. Unrelated global revisions do not change this fence;
	// a START or any pipeline edit between matching archives starts a new one.
	return m.findConfigurationRevision(latest.Config)
}

func (m *Manager) findConfigurationRevision(current *runtimev1alpha1.PipelineConfig) (uint64, bool) {
	var required uint64
	found := false
	for _, version := range m.state.Configurations {
		if version.Config.Pipeline.Id != current.Pipeline.Id {
			continue
		}
		if !proto.Equal(version.Config, current) {
			required, found = 0, false
			continue
		}
		if !found {
			required, found = version.Revision, true
		}
	}
	return required, found
}

func (m *Manager) ensureFullSyncReady(pipeline *corev1alpha1.Pipeline) (uint64, error) {
	// A resumed scan resends the in-flight batch, and the replay window overlaps
	// the scan, so loading must tolerate repeated rows.
	return m.ensureSyncReady(pipeline, "full sync", true, false)
}

// ensureKeyCommandReady checks current node assignments, acknowledgments and exclusive use of
// the pipeline. Only sync-keys requires upsert. On a live channel the Select node temporarily
// holds the incremental source.
func (m *Manager) ensureKeyCommandReady(pipeline *corev1alpha1.Pipeline, action string) (uint64, error) {
	return m.ensureSyncReady(pipeline, "key command", action == "sync-keys", m.channelStarted(pipeline))
}

// ensureSyncReady settles whether a command that takes the pipeline over, named what in the errors, can run
// now, and returns the configuration revision every node must acknowledge for it. A command that runs beside a
// started channel, live, does not need the pipeline to be stopped.
func (m *Manager) ensureSyncReady(pipeline *corev1alpha1.Pipeline, what string, upsert, live bool) (uint64, error) {
	if pipeline.Parameters.SelectorMode != "BINLOG" {
		return 0, errors.New(what + " requires a BINLOG pipeline")
	}
	current, err := m.pipelineConfiguration(pipeline)
	if err != nil {
		return 0, err
	}
	if len(pipeline.LoadNodes) == 0 || len(current.Pairs) == 0 {
		return 0, errors.New(what + " requires load nodes and at least one table mapping")
	}
	if upsert && pipeline.Parameters.ConflictPolicy != "UPSERT" {
		return 0, errors.New(what + " requires conflict policy UPSERT")
	}
	if live {
		if err := m.ensureNoHoldingCommand(pipeline); err != nil {
			return 0, err
		}
		if err := m.ensureNoPendingSourceCommand(pipeline); err != nil {
			return 0, err
		}
	} else if err := m.ensurePipelineStopped(pipeline); err != nil {
		return 0, err
	}
	revision, found := m.pipelineConfigurationRevision(pipeline)
	if !found {
		return 0, errors.New("wait for the current pipeline configuration to be distributed")
	}
	now := time.Now().UTC()
	for _, id := range pipelineNodes(pipeline) {
		index := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == id })
		if index < 0 {
			return 0, errors.New(what + " references an unknown node")
		}
		node := m.state.Snapshot.Nodes[index]
		applied, _ := m.pipelineConfigurationApplied(node, pipeline.Id, revision)
		if !node.Enabled || node.Status != "ONLINE" || metav1.Time(node.LastSeen).After(now.Add(time.Minute)) || now.Sub(metav1.Time(node.LastSeen)) > m.config.HeartbeatTimeoutDuration() || !applied {
			return 0, errors.New(what + " requires every assigned node online and acknowledging the current pipeline configuration")
		}
	}
	return revision, nil
}

func (m *Manager) ensureFullSyncConfigurations() error {
	for _, command := range m.state.Snapshot.Commands {
		if !holdsPipeline(command.Action) || !isActiveCommand(command.Status) {
			continue
		}
		index := slices.IndexFunc(m.state.Snapshot.Pipelines, func(pipeline *corev1alpha1.Pipeline) bool { return pipeline.Id == command.PipelineId })
		if index < 0 {
			return errFullSyncConflict
		}
		pipeline := iproto.CloneMessage(m.state.Snapshot.Pipelines[index])
		current, err := m.pipelineConfiguration(pipeline)
		if err != nil {
			return err
		}
		var accepted *runtimev1alpha1.PipelineConfig
		for _, pending := range m.state.Outbox {
			if pending.Kind != runtimev1alpha1.KindCommand || pending.ID != command.Id || pending.NodeID != command.NodeId {
				continue
			}
			if inForce := m.configurationAt(command.PipelineId, pending.Revision); inForce != nil {
				accepted = iproto.CloneMessage(inForce.Config)
			}
		}
		if accepted == nil || !proto.Equal(accepted, current) {
			return errFullSyncConflict
		}
		for _, id := range pipelineNodes(pipeline) {
			if !slices.ContainsFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == id && node.Enabled }) {
				return errFullSyncConflict
			}
		}
	}
	return nil
}

func (m *Manager) handleCommandAcknowledgment(envelope *runtimev1alpha1.Envelope, ack *runtimev1alpha1.Ack, now time.Time) (*runtimev1alpha1.Response, bool) {
	index := slices.IndexFunc(m.state.Snapshot.Commands, func(command *runtimev1alpha1.Command) bool {
		return command.Id == ack.Id && command.NodeId == envelope.NodeId
	})
	if index < 0 {
		return resources.Failure(400, "command acknowledgment does not belong to node"), false
	}
	command := m.state.Snapshot.Commands[index]
	if !isActiveCommand(command.Status) {
		return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
	}
	if runtimev1alpha1.PipelineInspection(command.Action) {
		if envelope.PipelineId != command.PipelineId {
			return resources.Failure(400, "inspection pipeline mismatch"), false
		}
		if ack.Success && command.Action == "read-position" {
			if !validBinlogPosition(ack.Position) {
				ack = ack.DeepCopy()
				ack.Success, ack.Message = false, "源库未返回可用的 Binlog 位点，原位点未改变。"
			} else {
				command.Position = ack.Position.DeepCopy()
			}
		}
	}
	if ack.Metadata != nil && (!slices.Contains([]string{"list-databases", "list-tables", "list-columns", "key-tables", "key-columns"}, command.Action) || validation.MetadataResult(ack.Metadata) != nil) {
		return resources.Failure(400, "invalid metadata acknowledgment"), false
	}
	if isFullSyncAction(command.Action) {
		if envelope.PipelineId != command.PipelineId {
			return resources.Failure(400, "full sync acknowledgment belongs to another pipeline"), false
		}
		if err := validateFullSyncProgress(ack.FullSync, ack.Success); err != nil {
			return resources.Failure(400, err.Error()), false
		}
		if staleFullSyncProgress(command.FullSync, ack.FullSync) {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		if err := validateFullSyncReplay(command, ack); err != nil {
			return resources.Failure(400, err.Error()), false
		}
		if staleFullSyncReplay(command.FullSync, ack.FullSync) {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		if previous := command.FullSync; previous != nil && ack.FullSync.Attempt > previous.Attempt && command.Status != "PENDING" {
			// A restarted scan is a fresh snapshot: a streaming attempt may have
			// published rows, which the next one sends again and UPSERT absorbs. Its
			// durable reports can replay out of order, so accept the newest valid
			// phase.
			if !activeFullSyncStage(previous.Stage) {
				return resources.Failure(409, "full sync can restart only an active attempt"), false
			}
		}
		if ack.FullSync.Stage == "COMPLETED" && command.FullSyncCompletion == "" && !validBinlogPosition(ack.Position) {
			return resources.Failure(400, "full sync completion requires a valid binlog position"), false
		}
		progress := iproto.CloneMessage(ack.FullSync)
		command.FullSync = progress
		command.Message = truncateReportMessage(ack.Message)
		command.At = metav1.Timestamp(now)
		if activeFullSyncStage(progress.Stage) {
			command.Status = "RUNNING"
			for i := range m.state.Outbox {
				pending := &m.state.Outbox[i]
				if pending.NodeID == envelope.NodeId && pending.Kind == runtimev1alpha1.KindCommand && pending.ID == ack.Id {
					pending.AcceptedAt = now
				}
			}
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), true
		}
	} else if ack.FullSync != nil {
		return resources.Failure(400, "command does not support full sync progress"), false
	}
	command.Status = "SUCCEEDED"
	if !ack.Success {
		command.Status = "FAILED"
	}
	command.Message = truncateReportMessage(ack.Message)
	command.CompletedAt = metav1.Timestamp(now)
	command.At = metav1.Timestamp(now)
	if ack.Metadata != nil {
		command.Metadata = ack.Metadata
	}
	if isFullSyncAction(command.Action) {
		command.Position = iproto.CloneMessage(ack.Position)
	}
	m.state.Outbox = slices.DeleteFunc(m.state.Outbox, func(pending statemodel.OutboundMessage) bool {
		return pending.NodeID == envelope.NodeId && pending.Kind == runtimev1alpha1.KindCommand && pending.ID == ack.Id
	})
	delete(m.lastCommandProbe, ack.Id)
	if isFullSyncAction(command.Action) && ack.Success {
		if err := m.completeFullSync(command); err != nil {
			return resources.Failure(500, "checkpoint initialization could not be persisted"), false
		}
	}
	return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), true
}

func isFullSyncAction(action string) bool { return action == "full-sync" }

// isKeyAction reports whether action corrects rows by their keys: sync-keys or delete-keys.
func isKeyAction(action string) bool { return runtimev1alpha1.KeyAction(action) }

// holdsPipeline reports whether a command of this action takes its pipeline over while it runs. Nothing may
// change the configuration of such a pipeline, restart it or start the channel until the command is done.
func holdsPipeline(action string) bool { return isFullSyncAction(action) || isKeyAction(action) }

func isActiveCommand(status string) bool { return status == "PENDING" || status == "RUNNING" }

func activeFullSyncStage(stage string) bool {
	return stage == "SCANNING" || stage == "STREAMING" || stage == "REPLAYING"
}

func validateFullSyncProgress(progress *runtimev1alpha1.FullSyncProgress, success bool) error {
	if progress == nil || progress.Attempt == 0 || progress.Tables > 10000 || progress.TotalBatches > 1000000 || !slices.Contains([]string{"SCANNING", "STREAMING", "REPLAYING", "COMPLETED", "FAILED"}, progress.Stage) || progress.LoadedRows > progress.ScannedRows || progress.CompletedBatches > progress.TotalBatches {
		return errors.New("invalid full sync progress")
	}
	if success && activeFullSyncStage(progress.Stage) {
		return errors.New("active full sync cannot report success")
	}
	if progress.Stage == "SCANNING" && (progress.LoadedRows != 0 || progress.CompletedBatches != 0) {
		return errors.New("scanning progress cannot contain loaded batches")
	}
	if progress.Stage == "REPLAYING" && (progress.LoadedRows != progress.ScannedRows || progress.CompletedBatches != progress.TotalBatches) {
		return errors.New("full sync replay requires every scanned row and batch loaded")
	}
	if progress.Stage == "COMPLETED" && (!success || progress.LoadedRows != progress.ScannedRows || progress.CompletedBatches != progress.TotalBatches) {
		return errors.New("full sync completion requires every scanned row and batch loaded")
	}
	if progress.Stage == "FAILED" && success {
		return errors.New("failed full sync cannot report success")
	}
	return nil
}

func staleFullSyncProgress(previous, next *runtimev1alpha1.FullSyncProgress) bool {
	if previous == nil {
		return false
	}
	if previous.Stage == "REPLAYING" && (next.Stage == "SCANNING" || next.Stage == "STREAMING") {
		return true
	}
	if previous.Attempt != next.Attempt {
		return next.Attempt < previous.Attempt
	}
	return previous.Stage == "STREAMING" && next.Stage == "SCANNING" || next.Tables < previous.Tables || next.ScannedRows < previous.ScannedRows || next.LoadedRows < previous.LoadedRows || next.TotalBatches < previous.TotalBatches || next.CompletedBatches < previous.CompletedBatches
}
