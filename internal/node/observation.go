package node

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// reportObservations commits one observation round before publication.
func (n *runtimeOwner) reportObservations() error {
	if len(n.observationIDs) != 0 || !n.lastObservationDone.IsZero() && time.Since(n.lastObservationDone) < n.config.HeartbeatIntervalDuration() {
		return nil
	}
	jobs := make([]journal.Publication, 0, 1+len(n.state.Config.Pipelines))
	add := func(kind, pipeline string, payload proto.Message) error {
		job, err := n.reportPublication(kind, pipeline, payload)
		if err != nil {
			return err
		}
		jobs = append(jobs, job)
		return nil
	}
	if n.pipelineID == "" {
		if err := add(runtimev1alpha1.KindHeartbeat, "", n.helloPayload()); err != nil {
			return err
		}
	}
	if n.transition != nil {
		return n.persistObservationRound(jobs)
	}
	for _, pc := range n.state.Config.Pipelines {
		id := pc.Pipeline.Id
		if !slices.Contains(pc.Pipeline.SelectNodes, n.config.GetId()) || !strings.EqualFold(pc.Channel.Status, "START") {
			// Stopped and paused states are reported durably when their config
			// transition finishes. Repeating one report per inactive pipeline on
			// every heartbeat can starve configuration and command acknowledgments.
			continue
		}
		status := "IDLE"
		if active, ok := n.selected[id]; ok {
			current := iproto.CloneMessage(n.state.Controls[id])
			w, exists := n.workers["source/"+id]
			if exists && active.Generation == current.Generation && active.Leadership == current.Leadership && active.Epoch == current.Epoch {
				select {
				case <-w.done:
					delete(n.selected, id)
				default:
					status = "RUNNING"
				}
			} else {
				delete(n.selected, id)
			}
		}
		if err := add(runtimev1alpha1.KindStatus, id, &telemetryv1alpha1.NodeStatus{PipelineId: id, Stage: "SELECT", Status: status, Position: n.state.Positions[id], At: metav1.Timestamp(time.Now().UTC())}); err != nil {
			return err
		}
	}
	return n.persistObservationRound(jobs)
}

// reportHeartbeat makes the heartbeat of the node as the whole observation round, when the round
// before it is done and the heartbeat interval has passed since. A heartbeat that cannot be kept
// is said not to be: it is retried on the next tick, and until it is the Manager sees the node as
// offline.
func (n *runtimeOwner) reportHeartbeat() {
	if len(n.observationIDs) != 0 || !n.lastObservationDone.IsZero() && time.Since(n.lastObservationDone) < n.config.HeartbeatIntervalDuration() {
		return
	}
	job, err := n.reportPublication(runtimev1alpha1.KindHeartbeat, "", n.helloPayload())
	if err == nil {
		err = n.persistObservationRound([]journal.Publication{job})
	}
	if err != nil {
		n.noteReportFailure(runtimev1alpha1.KindHeartbeat, "", err)
	}
}

func (n *runtimeOwner) persistObservationRound(jobs []journal.Publication) error {
	if err := n.persistReports(jobs); err != nil {
		return err
	}
	n.observationIDs = make(map[string]bool, len(jobs))
	for _, job := range jobs {
		n.observationIDs[job.ID] = true
	}
	return nil
}

// finishObservationReports completes the observation round after durable removal of its reports.
func (n *runtimeOwner) finishObservationReports(removed []journal.Publication) {
	if len(n.observationIDs) == 0 {
		return
	}
	for _, job := range removed {
		delete(n.observationIDs, job.ID)
	}
	if len(n.observationIDs) == 0 {
		n.lastObservationDone = time.Now()
	}
}

// persistReports saves independently encoded reports in the node outbox.
func (n *runtimeOwner) persistReports(jobs []journal.Publication) error {
	if len(jobs) == 0 {
		return nil
	}
	if n.outboxCount("report")+len(jobs) > outboxLimit("report") {
		return errors.New("node report outbox is full")
	}
	ids := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		if !metav1.ValidID(job.ID) || job.BatchID != "" || ids[job.ID] {
			return errors.New("invalid observation report identity")
		}
		if _, exists := n.state.Outbox[job.ID]; exists {
			return errors.New("observation report identity already exists")
		}
		ids[job.ID] = true
	}
	before := n.state
	outbox := make(map[string]journal.Publication, len(n.state.Outbox)+len(jobs))
	maps.Copy(outbox, n.state.Outbox)
	for _, job := range jobs {
		outbox[job.ID] = job
	}
	n.state.Outbox = outbox
	if err := n.save(); err != nil {
		n.state = before
		return err
	}
	for _, job := range jobs {
		n.enqueue(job)
	}
	return nil
}
