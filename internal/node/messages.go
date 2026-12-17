package node

import (
	"slices"

	"google.golang.org/protobuf/proto"
	"xdts.io/mysql/internal/iproto"
)

func (r requestMessage) owned() requestMessage {
	r.deferredIDs = slices.Clone(r.deferredIDs)
	r.stageRecord = *r.stageRecord.DeepCopy()
	if r.checkpointBodies != nil {
		bodies := make([][]byte, len(r.checkpointBodies))
		for i, body := range r.checkpointBodies {
			bodies[i] = append([]byte(nil), body...)
		}
		r.checkpointBodies = bodies
	}
	r.control = copyMessage(r.control)
	r.envelope = copyMessage(r.envelope)
	r.batch = copyMessage(r.batch)
	r.metric = copyMessage(r.metric)
	r.status = copyMessage(r.status)
	r.command = copyMessage(r.command)
	r.verify = copyMessage(r.verify)
	r.log = copyMessage(r.log)
	r.ackEnvelope = copyMessage(r.ackEnvelope)
	r.fullSync.Position = copyMessage(r.fullSync.Position)
	r.fullSync.Progress = copyMessage(r.fullSync.Progress)
	return r
}

// withDefaults supplies zero messages for omitted telemetry and control fields.
func (r requestMessage) withDefaults() requestMessage {
	if r.control == nil {
		r.control = iproto.CloneMessage(r.control)
	}
	if r.batch == nil {
		r.batch = iproto.CloneMessage(r.batch)
	}
	if r.metric == nil {
		r.metric = iproto.CloneMessage(r.metric)
	}
	if r.status == nil {
		r.status = iproto.CloneMessage(r.status)
	}
	if r.command == nil {
		r.command = iproto.CloneMessage(r.command)
	}
	if r.log == nil {
		r.log = iproto.CloneMessage(r.log)
	}
	return r
}

func (r responseMessage) owned() responseMessage {
	r.stageRecord = *r.stageRecord.DeepCopy()
	r.cfg = copyMessage(r.cfg)
	r.position = iproto.CloneMessage(r.position)
	r.pending = iproto.CloneMessage(r.pending)
	r.control = iproto.CloneMessage(r.control)
	r.fullSync.Position = iproto.CloneMessage(r.fullSync.Position)
	r.fullSync.Progress = iproto.CloneMessage(r.fullSync.Progress)
	if r.checkpointMarker != nil {
		r.checkpointMarker = append([]byte(nil), r.checkpointMarker...)
	}
	if r.window != nil {
		r.window = append(r.window[:0:0], r.window...)
		for i, batch := range r.window {
			r.window[i] = copyMessage(batch)
		}
	}
	return r
}

// copyMessage preserves absence while detaching a generated message from its sender.
func copyMessage[T proto.Message](message T) T { return proto.Clone(message).(T) }
