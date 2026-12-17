package manager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/manager/validation"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/internal/transport/p2p"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (m *Manager) ownsReportPipeline(nodeID, pipelineID string, revision uint64) bool {
	if validation.NodeOwnsPipeline(m.state.Snapshot, nodeID, pipelineID) {
		return true
	}
	if revision > m.state.Snapshot.Revision {
		return false
	}
	for _, archive := range m.state.Configurations {
		pipeline := archive.GetConfig().GetPipeline()
		// A log may wait in the owner mailbox while a newer configuration
		// removes its pipeline. Encoding uses that newer revision, so any prior
		// published ownership is sufficient to accept this historical log.
		if archive.Revision <= revision && pipeline.GetId() == pipelineID && (slices.Contains(pipeline.SelectNodes, nodeID) || slices.Contains(pipeline.ExtractNodes, nodeID) || slices.Contains(pipeline.LoadNodes, nodeID)) {
			return true
		}
	}
	return false
}

type historicalCommandReader interface {
	HistoricalCommand(context.Context, string) (*runtimev1alpha1.Command, error)
}

func (m *Manager) handleHistoricalCommandAck(envelope *runtimev1alpha1.Envelope, ack *runtimev1alpha1.Ack) (*runtimev1alpha1.Response, bool) {
	reader, ok := m.store.(historicalCommandReader)
	if !ok {
		return resources.Failure(400, "command acknowledgment does not belong to node"), false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	command, err := reader.HistoricalCommand(ctx, ack.Id)
	if err != nil {
		return resources.Failure(503, "command history is unavailable"), false
	}
	if command == nil || command.NodeId != envelope.NodeId || command.PipelineId != envelope.PipelineId || isActiveCommand(command.Status) {
		return resources.Failure(400, "command acknowledgment does not belong to node"), false
	}
	// Terminal commands have already committed their effects. Their retained
	// history is an ownership tombstone, never a reason to execute them again.
	return resources.Success(200, &p2p.ReportAck{}), false
}

func (m *Manager) receiveNodeReports(ctx context.Context, batch p2p.ReportBatch) error {
	body, err := batch.Marshal()
	if err != nil {
		return err
	}
	response, err := m.AsyncCall(ctx, &runtimev1alpha1.Request{Resource: "_node_reports", Body: body})
	if err != nil || response.Status >= http.StatusInternalServerError {
		return transport.ErrNack
	}
	if response.Status != http.StatusOK {
		return p2p.ErrUnauthorized
	}
	return nil
}

func (m *Manager) validateReportProgress() error {
	for key, value := range m.state.ReportProgress {
		if err := value.Validate(key); err != nil {
			return err
		}
	}
	return nil
}

// handleNodeReports applies authenticated records and progress in the same owner transaction.
// Invalid records are logged and skipped. Revision conflicts and storage failures cause the
// entire batch to be retried.
func (m *Manager) handleNodeReports(body []byte) (*runtimev1alpha1.Response, bool) {
	batch, err := p2p.DecodeReportBatch(body)
	if err != nil {
		return resources.Failure(400, "invalid report batch"), false
	}
	// Authenticate every envelope, including duplicate prefixes. A high-water
	// mark is never a substitute for checking the current Node's identity.
	for _, record := range batch.Records {
		envelope, err := runtimev1alpha1.DecodeEnvelope(record.Body)
		if err != nil || envelope.NodeId != batch.NodeID || !envelope.Verify(m.state.NodeSecrets[batch.NodeID]) {
			return resources.Failure(403, "invalid node report identity"), false
		}
		if envelope.Revision > m.state.Snapshot.Revision {
			return resources.Failure(409, "node report configuration is newer than manager"), false
		}
	}
	key := batch.NodeID + "/" + batch.Stream
	progress := m.state.ReportProgress[key]
	changed := false
	for _, record := range batch.Records {
		sum := sha256.Sum256(record.Body)
		digest := hex.EncodeToString(sum[:])
		if record.Sequence <= progress.Sequence {
			if record.Sequence == progress.Sequence && digest != progress.Digest {
				return resources.Failure(409, "node report sequence reused with different contents"), false
			}
			continue
		}
		response, _ := m.handleNodeReport(record.Body, true)
		if response.Status == http.StatusBadRequest {
			slog.Warn("node report rejected", slog.String("node_id", batch.NodeID), slog.Uint64("sequence", record.Sequence), slog.String("reason", response.Error))
		} else if response.Status != http.StatusOK {
			return response, false
		}
		progress = statemodel.ReportProgress{Sequence: record.Sequence, Digest: digest}
		changed = true
	}
	if changed {
		if m.state.ReportProgress == nil {
			m.state.ReportProgress = make(map[string]statemodel.ReportProgress)
		}
		m.state.ReportProgress[key] = progress
	}
	return resources.Success(200, &p2p.ReportAck{Stream: batch.Stream, Sequence: batch.Records[len(batch.Records)-1].Sequence}), changed
}

func reportEventTime(at, envelope *timestamppb.Timestamp, now time.Time, resume bool) (time.Time, bool) {
	if !resume {
		return now, true
	}
	if at == nil {
		at = envelope
	}
	if at == nil || at.CheckValid() != nil {
		return time.Time{}, false
	}
	value := metav1.Time(at)
	return value, value.Year() >= 1000 && value.Year() <= 9999
}
