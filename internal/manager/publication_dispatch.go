package manager

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/consistency"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/manager/validation"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const publicationClaimTTL = 20 * time.Second

// publicationRetryDelay is the wait after a message could not be published. It doubles
// with each failure in a row, up to publicationRetryMaxDelay.
const publicationRetryDelay = time.Second
const publicationRetryMaxDelay = time.Minute
const configurationRetryDelay = 10 * time.Second
const commandRetryDelay = 5 * time.Second

// publicationFailed counts one more failed publication of a message and returns how long
// to wait before the next one. The counts are this instance's own and are not persisted:
// they only pace the retries, which the durable DispatchUntil that every instance
// honors then bounds.
func (m *Manager) publicationFailed(id string) time.Duration {
	if m.publicationFailures == nil {
		m.publicationFailures = make(map[string]int)
	}
	m.publicationFailures[id]++
	return publicationFailureDelay(m.publicationFailures[id])
}

// releasePublicationRetries makes the messages of a node that has just reported in due
// again. What held them back, the interval after failed attempts, was about a node that
// was away. A message that an instance has claimed stays with its claim.
func (m *Manager) releasePublicationRetries(nodeID string) {
	for i := range m.state.Outbox {
		pending := &m.state.Outbox[i]
		if pending.NodeID != nodeID {
			continue
		}
		delete(m.publicationFailures, pending.ID)
		if pending.DispatchToken == "" {
			pending.DispatchUntil = time.Time{}
		}
	}
}

// handlePublicationClaimRequest claims the latest committed version of an outbound message.
func (m *Manager) handlePublicationClaimRequest(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	now := time.Now().UTC()
	for i := range m.state.Outbox {
		pending := &m.state.Outbox[i]
		if pending.ID != req.Id {
			continue
		}
		// Local enqueue time is only a scheduling hint. The claim uses the
		// persisted progress and retry deadlines shared by every instance.
		if !m.publicationDueAt(*pending, now, time.Time{}) || !m.preparePublication(pending) {
			return &runtimev1alpha1.Response{Status: 204}, false
		}
		pending.DispatchToken = metav1.NewID()
		pending.DispatchUntil = now.Add(publicationClaimTTL)
		return resources.Success(200, *pending), true
	}
	return &runtimev1alpha1.Response{Status: 204}, false
}

func (m *Manager) preparePublication(pending *statemodel.OutboundMessage) bool {
	nodeIndex := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == pending.NodeID })
	if nodeIndex < 0 || pending.Revision > m.state.Snapshot.Revision || pending.Route != iproto.NodeRoute(pending.NodeID, pending.Kind) {
		return false
	}
	envelope, err := runtimev1alpha1.DecodeEnvelope(pending.Body)
	if err != nil || envelope.NodeId != pending.NodeID || envelope.Kind != pending.Kind || envelope.Revision != pending.Revision || !envelope.Verify(m.state.NodeSecrets[pending.NodeID]) {
		return false
	}
	switch pending.Kind {
	case runtimev1alpha1.KindConfig:
		var runtime = &runtimev1alpha1.RuntimeConfig{}
		return envelope.Id == pending.ID && envelope.DecodePayload(runtime) == nil && runtime.NodeId == pending.NodeID && runtime.Revision == pending.Revision
	case runtimev1alpha1.KindCommand:
		node := m.state.Snapshot.Nodes[nodeIndex]
		if !node.Enabled {
			return false
		}
		command := &runtimev1alpha1.Command{}
		if envelope.DecodePayload(command) != nil || command.Id != pending.ID || command.NodeId != pending.NodeID || command.PipelineId != envelope.PipelineId {
			return false
		}
		if runtimev1alpha1.VerifyAction(command.Action) {
			// A stage of a consistency check is not one of the commands of the node that are kept. The cycle that waits
			// for its answer is what says that it is valid.
			return m.validVerifyPublication(command)
		}
		if !slices.ContainsFunc(m.state.Snapshot.Commands, func(value *runtimev1alpha1.Command) bool {
			return value.Id == pending.ID && value.NodeId == pending.NodeID && value.PipelineId == command.PipelineId && isActiveCommand(value.Status)
		}) {
			return false
		}
		legacyDelete := command.Action == consistency.DeleteKeys && !m.explicitKeyCommand(command)
		if legacyDelete {
			command.Action = runtimev1alpha1.RepairDeleteKeys
		}
		if isKeyAction(command.Action) && !m.validKeyPublication(command) {
			return false
		}
		if command.Action == runtimev1alpha1.RepairDeleteKeys && (command.PipelineId == "" || !slices.Contains(node.GetSystem().GetCapabilities(), runtimev1alpha1.CapabilityVerifyRepairDelete)) {
			return false
		}
		if command.PipelineId == "" {
			return true
		}
		for _, pipeline := range m.state.Snapshot.Pipelines {
			if pipeline.Id != command.PipelineId {
				continue
			}
			if runtimev1alpha1.PipelineInspection(command.Action) || holdsPipeline(command.Action) || command.Action == "cancel-full-sync" || command.Action == "reset-position" || command.Action == "delete-position" {
				if !slices.Contains(pipeline.SelectNodes, pending.NodeID) {
					return false
				}
				if legacyDelete {
					return m.upgradeRepairDeletePublication(pending, command)
				}
				return true
			}
			return validation.NodeOwnsPipelineStage(pipeline, pending.NodeID, "PIPELINE")
		}
	}
	return false
}

// Keep the command ID so the node can return the current state if it already received the legacy command.
func (m *Manager) upgradeRepairDeletePublication(pending *statemodel.OutboundMessage, command *runtimev1alpha1.Command) bool {
	if command.ValidateKeyArguments() != nil {
		return false
	}
	envelope, err := runtimev1alpha1.NewEnvelope(pending.Kind, pending.NodeID, command.PipelineId, pending.Revision, command)
	if err != nil {
		return false
	}
	body, err := envelope.Encode(m.state.NodeSecrets[pending.NodeID])
	if err != nil {
		return false
	}
	pending.Body = body
	return true
}

func (m *Manager) validKeyPublication(command *runtimev1alpha1.Command) bool {
	mayBeTruncated := slices.ContainsFunc(command.Keys, func(key *runtimev1alpha1.KeyTuple) bool {
		return consistency.KeyMayBeTruncated(key.GetValues())
	})
	if command.Action == runtimev1alpha1.RepairDeleteKeys {
		return !mayBeTruncated
	}
	if command.Action != consistency.DeleteKeys && !mayBeTruncated {
		return true
	}
	return m.explicitKeyCommand(command)
}

func (m *Manager) explicitKeyCommand(command *runtimev1alpha1.Command) bool {
	return slices.ContainsFunc(m.state.Snapshot.Audit, func(record *telemetryv1alpha1.AuditRecord) bool {
		return record.GetResource() == "commands/"+command.Id && record.GetUserId() != ""
	})
}

func (m *Manager) handlePublicationResult(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	if !m.usesAtomicState() {
		delete(m.inFlight, req.Id)
	}
	if len(req.Body) == 0 {
		return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
	}
	var result runtimev1alpha1.DeliveryResult
	if resources.DecodeStrict(req.Body, &result) != nil || !statemodel.ValidUUID(result.Token) {
		return resources.Failure(400, "invalid publication completion"), false
	}
	for i := range m.state.Outbox {
		pending := &m.state.Outbox[i]
		if pending.ID != req.Id || pending.DispatchToken != result.Token {
			continue
		}
		pending.DispatchToken = ""
		var delay time.Duration
		if !result.Sent {
			delay = m.publicationFailed(pending.ID)
		} else {
			delete(m.publicationFailures, pending.ID)
			switch {
			case pending.Kind == runtimev1alpha1.KindConfig:
				delay = configurationRetryDelay
			case !pending.AcceptedAt.IsZero():
				delay = commandProgressProbeInterval
			default:
				delay = commandRetryDelay
			}
		}
		pending.DispatchUntil = time.Now().UTC().Add(delay)
		return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), true
	}
	return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
}

func (m *Manager) claimPublication(ctx context.Context, id string) (statemodel.OutboundMessage, bool, error) {
	bounded, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	response, err := m.AsyncCall(bounded, &runtimev1alpha1.Request{Resource: "_dispatch", Id: id})
	if err != nil {
		return statemodel.OutboundMessage{}, false, err
	}
	if response.Status == 204 {
		return statemodel.OutboundMessage{}, false, nil
	}
	if response.Error != "" || response.Status != 200 {
		return statemodel.OutboundMessage{}, false, errors.New("publication claim unavailable")
	}
	var pending statemodel.OutboundMessage
	if json.Unmarshal(response.Body, &pending) != nil || pending.ID != id || !statemodel.ValidUUID(pending.DispatchToken) {
		return statemodel.OutboundMessage{}, false, errors.New("invalid publication claim")
	}
	return pending, true, nil
}

func (m *Manager) completePublication(ctx context.Context, pending statemodel.OutboundMessage, sent bool) {
	body, _ := json.Marshal(&runtimev1alpha1.DeliveryResult{Token: pending.DispatchToken, Sent: sent})
	bounded, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	_, _ = m.AsyncCall(bounded, &runtimev1alpha1.Request{Resource: "_publication", Id: pending.ID, Body: body})
}

// publicationFailureDelay is how long to wait before the next attempt, after the given
// number of failures in a row. A node that cannot be reached stays unreachable for a
// while, and every attempt is two state transactions that every other Manager instance
// has to notice, besides the time the publisher spends on it.
func publicationFailureDelay(failures int) time.Duration {
	delay := publicationRetryDelay
	for i := 1; i < failures && delay < publicationRetryMaxDelay; i++ {
		delay *= 2
	}
	return min(delay, publicationRetryMaxDelay)
}
