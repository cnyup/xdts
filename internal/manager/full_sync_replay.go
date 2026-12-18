package manager

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"github.com/go-mysql-org/go-mysql/mysql"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func replayGTID(position *corev1alpha1.Position) (mysql.GTIDSet, error) {
	if position.GetGtid() == "" || !validBinlogPosition(position) {
		return nil, errors.New("full sync replay requires a valid GTID position")
	}
	return mysql.ParseGTIDSet("mysql", position.GetGtid())
}

func validateFullSyncReplay(command *runtimev1alpha1.Command, ack *runtimev1alpha1.Ack) error {
	progress := ack.FullSync
	hasReplay := progress.ReplayGoal != "" || progress.ReplayRead != nil || progress.ReplayApplied != nil || progress.BlockingBatchId != ""
	if command.FullSyncCompletion == "" {
		if hasReplay || progress.Stage == "REPLAYING" {
			return errors.New("full sync replay was not requested")
		}
		return nil
	}
	if !hasReplay && progress.Stage != "REPLAYING" && progress.Stage != "COMPLETED" {
		return nil
	}
	if progress.Stage != "REPLAYING" && progress.Stage != "COMPLETED" && progress.Stage != "FAILED" {
		return errors.New("full sync replay progress has an invalid stage")
	}
	if progress.BlockingBatchId != "" && (!metav1.ValidID(progress.BlockingBatchId) || progress.Stage == "COMPLETED") {
		return errors.New("invalid full sync blocking batch")
	}
	goal, err := replayGTID(&corev1alpha1.Position{Gtid: progress.ReplayGoal})
	if err != nil {
		return err
	}
	if previous := command.GetFullSync().GetReplayGoal(); previous != "" {
		known, err := replayGTID(&corev1alpha1.Position{Gtid: previous})
		if err != nil || !known.Equal(goal) {
			return errors.New("full sync replay goal changed")
		}
	}
	var read, applied mysql.GTIDSet
	if progress.ReplayRead != nil {
		read, err = replayGTID(progress.ReplayRead)
		if err != nil {
			return err
		}
	}
	if progress.ReplayApplied != nil {
		applied, err = replayGTID(progress.ReplayApplied)
		if err != nil {
			return err
		}
		if read != nil && !read.Contain(applied) {
			return errors.New("full sync replay committed position exceeds its read position")
		}
	}
	if progress.Stage == "COMPLETED" {
		final, err := replayGTID(ack.Position)
		if err != nil || applied == nil || !applied.Contain(goal) || !final.Contain(goal) {
			return errors.New("full sync completion has not committed its GTID goal")
		}
		if !applied.Contain(final) {
			return errors.New("full sync completion position exceeds its committed position")
		}
	}
	return nil
}

func staleFullSyncReplay(previous, next *runtimev1alpha1.FullSyncProgress) bool {
	if previous.GetStage() != "REPLAYING" || next.Stage != "REPLAYING" {
		return false
	}
	// Replay opens the binlog at the last target commit on a new attempt.
	// Its read cursor may rewind, while committed progress remains durable.
	return !replayPositionIncludes(next.ReplayApplied, previous.ReplayApplied) ||
		next.Attempt == previous.Attempt && !replayPositionIncludes(next.ReplayRead, previous.ReplayRead)
}

func replayPositionIncludes(current, previous *corev1alpha1.Position) bool {
	if previous == nil {
		return true
	}
	old, err := replayGTID(previous)
	if err != nil {
		return false
	}
	next, err := replayGTID(current)
	return err == nil && next.Contain(old)
}

func (m *Manager) fullSyncAutoStartChannel(pipeline *corev1alpha1.Pipeline) (*corev1alpha1.Channel, error) {
	for _, peer := range m.state.Snapshot.Pipelines {
		if peer.ChannelId == pipeline.ChannelId && peer.Id != pipeline.Id {
			return nil, errors.New("automatic incremental start requires a channel with only this pipeline")
		}
	}
	if pipeline.GetParameters().GetServerId() == 0 {
		return nil, errors.New("automatic incremental start requires a binlog server id")
	}
	for _, channel := range m.state.Snapshot.Channels {
		if channel.Id == pipeline.ChannelId && (channel.Status == "STOP" || channel.Status == "PAUSE") {
			return channel, nil
		}
	}
	return nil, errors.New("automatic incremental start requires a stopped or paused channel")
}

// completeFullSync runs in the report's Manager state transaction. The
// terminal command, checkpoint marker and any START configuration are saved together.
func (m *Manager) completeFullSync(command *runtimev1alpha1.Command) error {
	if command.FullSyncCompletion != runtimev1alpha1.FullSyncStartIncremental {
		return m.markCheckpointInitialized(command.PipelineId)
	}
	pipelineIndex := slices.IndexFunc(m.state.Snapshot.Pipelines, func(pipeline *corev1alpha1.Pipeline) bool { return pipeline.Id == command.PipelineId })
	if pipelineIndex < 0 {
		return errors.New("full sync pipeline is absent")
	}
	pipeline := m.state.Snapshot.Pipelines[pipelineIndex]
	channel, err := m.fullSyncAutoStartChannel(pipeline)
	if err == nil {
		if m.state.Snapshot.Revision == ^uint64(0) {
			return errors.New("configuration revision exhausted")
		}
		initialized := pipeline.CheckpointInitialized
		pipeline.CheckpointInitialized = true
		body, _ := json.Marshal(&apiv1alpha1.ChannelStateRequest{Status: "START"})
		response, changed := m.applyWrite(&runtimev1alpha1.Request{Resource: "channels/state", Method: http.MethodPost, Id: channel.Id, Body: body}, false)
		if changed && response.Error == "" {
			return nil
		}
		// applyWrite restored its own snapshot, taken after the marker was set.
		// Restore the marker too so the stopped configuration is published below.
		m.state.Snapshot.Pipelines[pipelineIndex].CheckpointInitialized = initialized
		if response.Status >= http.StatusInternalServerError {
			return errors.New(response.Error)
		}
		err = errors.New(response.Error)
	}
	for _, current := range m.state.Snapshot.Commands {
		if current.Id == command.Id {
			current.Status = "FAILED"
			current.FullSync.Stage = "FAILED"
			current.Message = truncateReportMessage("full sync reached its GTID goal, but incremental start was refused: " + err.Error())
			break
		}
	}
	return m.markCheckpointInitialized(command.PipelineId)
}
