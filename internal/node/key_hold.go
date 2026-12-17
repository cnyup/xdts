package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Live key corrections pause the local source and drain pending batches.
// The channel stays active and the source resumes at its original checkpoint.
const (
	keyStopWait  = 30 * time.Second
	keyDrainWait = time.Minute
	keyDrainPoll = 200 * time.Millisecond
	keyLiveLimit = 5 * time.Minute
)

// holdSource takes the incremental source of the pipeline of a key command over and waits until nothing of it is
// left in flight. When it returns without an error the command may correct its keys.
func (n *runtimeOwner) holdSource(ctx context.Context, cmd *runtimev1alpha1.Command) error {
	hold := n.submit(ctx, requestMessage{kind: "key-hold", command: cmd})
	if hold.err != nil {
		return hold.err
	}
	slog.Info("key command took over pipeline source", slog.String("pipeline_id", cmd.PipelineId), slog.String("command_id", cmd.Id), slog.String("action", cmd.Action))
	if hold.stopped != nil {
		timer := time.NewTimer(keyStopWait)
		defer timer.Stop()
		select {
		case <-hold.stopped:
		case <-timer.C:
			slog.Warn("pipeline source did not stop for a key command", slog.String("pipeline_id", cmd.PipelineId), slog.String("command_id", cmd.Id), slog.Duration("waited", keyStopWait))
			return fmt.Errorf("the source worker of the pipeline did not stop within %s", keyStopWait)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// What the source published before it stopped is delivered by the owner, which publishes the head of a
	// window of a started channel whether or not the source runs, and the target acknowledges it.
	deadline := time.NewTimer(keyDrainWait)
	defer deadline.Stop()
	poll := time.NewTicker(keyDrainPoll)
	defer poll.Stop()
	for {
		drained := n.submit(ctx, requestMessage{kind: "key-drained", pipeline: cmd.PipelineId})
		if drained.err != nil {
			return drained.err
		}
		if drained.applied {
			return nil
		}
		select {
		case <-poll.C:
		case <-deadline.C:
			slog.Warn("pipeline did not drain for a key command", slog.String("pipeline_id", cmd.PipelineId), slog.String("command_id", cmd.Id), slog.Duration("waited", keyDrainWait))
			return fmt.Errorf("the pipeline still had batches awaiting acknowledgement after %s: its target did not commit them", keyDrainWait)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// handleKeyRequest serves the requests with which a key command takes the incremental source of its pipeline over,
// asks whether the pipeline has been drained, and tells the source up to where it replays updates as inserts.
// It reports whether the request was one of them.
func (n *runtimeOwner) handleKeyRequest(_ context.Context, request requestMessage) bool {
	switch request.kind {
	case "key-hold":
		request.respond(n.holdPipelineSource(request.command))
	case "key-drained":
		_, pending := n.state.Pending[request.pipeline]
		request.respond(responseMessage{applied: !pending && len(n.state.Windows[request.pipeline]) == 0})
	case "key-replay-window":
		request.respond(responseMessage{err: n.armReplayWindow(request.command, request.high)})
	default:
		return false
	}
	return true
}

// holdPipelineSource makes the pipeline of a running key command the command's own and tells its source worker to
// stop. The conditions are those that the command was taken under, settled again: the owner is the one that has to
// be right, and what it sees may have changed while the command checked the source. It answers with the signal
// that the worker has stopped, or none when the pipeline had no source worker.
func (n *runtimeOwner) holdPipelineSource(cmd *runtimev1alpha1.Command) responseMessage {
	kept, known := n.state.Commands[cmd.Id]
	if !known || kept.Status != "running" || !isKeyCommand(kept.Action) {
		return responseMessage{err: errors.New("key command is no longer running")}
	}
	if holder, held := n.keyHolds[cmd.PipelineId]; held && holder != cmd.Id {
		return responseMessage{err: errors.New("another key command holds the pipeline")}
	}
	if _, refusal := n.keySyncPipeline(cmd); refusal != "" {
		return responseMessage{err: errors.New(refusal)}
	}
	n.keyHolds[cmd.PipelineId] = cmd.Id
	var stopped <-chan struct{}
	if source, exists := n.workers["source/"+cmd.PipelineId]; exists {
		// The worker stays in the table until it has exited, which the tick notices: a source that is slow to stop
		// is not joined by a second one when the command is done before it has.
		// Interrupt only the reader. A reserved batch may still need Lua
		// before it can be published and drained by the owner.
		source.stopReading()
		stopped = source.done
	}
	return responseMessage{stopped: stopped}
}

// armReplayWindow tells the source of the pipeline of a key command up to where it replays updates as inserts: the
// rows that the command corrected were read after the checkpoint, so the stream applies some of what they
// already contain once more. The window is kept before the command is done, so the source finds it when it starts.
func (n *runtimeOwner) armReplayWindow(cmd *runtimev1alpha1.Command, high string) error {
	if n.keyHolds[cmd.PipelineId] != cmd.Id {
		return errors.New("key command no longer holds the pipeline")
	}
	if _, err := mysql.ParseGTIDSet("mysql", high); err != nil {
		return errors.New("invalid replay window gtid")
	}
	if n.state.ReplayWindows == nil {
		n.state.ReplayWindows = make(map[string]string)
	}
	n.state.ReplayWindows[cmd.PipelineId] = high
	// A save that fails rolls the state back to what is durable, the window with it.
	return n.save()
}

// releaseKeyHold gives the incremental source of the pipeline back when the command that took it over is done. The
// source starts again on the next tick, from the checkpoint that the command left where it was.
func (n *runtimeOwner) releaseKeyHold(cmd *runtimev1alpha1.Command) {
	if n.keyHolds[cmd.PipelineId] != cmd.Id {
		return
	}
	delete(n.keyHolds, cmd.PipelineId)
	n.sourceRestarts.forget(cmd.PipelineId)
	slog.Info("key command released pipeline source", slog.String("pipeline_id", cmd.PipelineId), slog.String("command_id", cmd.Id), slog.String("status", cmd.Status))
}

// checkpointGTID is the GTID set that the checkpoint of the pipeline has reached, or nothing when the checkpoint
// is a file and an offset. The replay window that closes the overlap of a key command with the stream is closed by
// the GTID set of the stream, so it needs the checkpoint to have one.
func (n *runtimeOwner) checkpointGTID(pipeline string) string {
	if gtid := n.state.Controls[pipeline].GetPosition().GetGtid(); gtid != "" {
		return gtid
	}
	return n.state.Positions[pipeline].GetGtid()
}

// keyHeldSentence says for how long a key command kept the incremental source of its pipeline from reading. It is
// empty for a command that did not.
func keyHeldSentence(held time.Duration) string {
	if held <= 0 {
		return ""
	}
	return fmt.Sprintf("; the incremental source was held for %s", held.Round(100*time.Millisecond))
}
