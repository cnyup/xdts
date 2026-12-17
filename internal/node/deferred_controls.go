package node

import (
	"errors"
	"log/slog"
	"sort"
	"time"

	"xdts.io/mysql/internal/transport"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Deferred controls can precede their configuration or claim. Bound their count, size and age
// while waiting for authentication. Evicting the oldest entry avoids blocking the ordered
// queue shared by all pipelines.
const (
	maxDeferredControls     = 256
	maxDeferredControlSize  = 256 << 10
	maxDeferredControlBytes = 2 << 20
	maxDeferredControlAge   = 24 * time.Hour
)

// deferredControl tracks an incoming control while it waits for its dependencies.
type deferredControl struct {
	at       time.Time
	revision uint64
	size     int
}

// deferControl keeps a control that cannot be applied yet, and saves the state.
func (n *runtimeOwner) deferControl(envelope *runtimev1alpha1.Envelope, now time.Time) error {
	kept, err := n.keepDeferredControl(envelope, now)
	if err != nil || !kept {
		return err
	}
	return n.save()
}

// keepDeferredControl adds a control to the deferred ones, within the limits, and
// reports whether it did. A control that is too large to ever be kept is rejected for
// good. One that is already older than any deferred control may be is accepted and
// dropped: what it waited for is not coming.
func (n *runtimeOwner) keepDeferredControl(envelope *runtimev1alpha1.Envelope, now time.Time) (bool, error) {
	body, err := envelope.Marshal()
	if err != nil {
		return false, err
	}
	if len(body) > maxDeferredControlSize {
		return false, transport.Permanent(errors.New("pipeline control exceeds size limit"))
	}
	at := envelope.At.AsTime()
	if now.Sub(at) > maxDeferredControlAge {
		slog.Warn("stale deferred pipeline control dropped", slog.String("pipeline_id", envelope.PipelineId), slog.Duration("age", now.Sub(at)))
		return false, nil
	}
	n.state.DeferredControls[envelope.Id] = body
	n.deferredControls()[envelope.Id] = deferredControl{at: at, revision: envelope.Revision, size: len(body)}
	n.trimDeferredControls(now, envelope.Id)
	return true, nil
}

// deferredControlsReady reports whether a deferred control has something to be tried
// against: one issued under a revision this node has reached can be routed to its
// pipeline, or dropped if the pipeline is gone. One that was issued under a later
// revision waits for the configuration to change, which starts a reconcile of its own.
func (n *runtimeOwner) deferredControlsReady() bool {
	for _, control := range n.deferredControls() {
		if control.revision <= n.state.Config.Revision {
			return true
		}
	}
	return false
}

// expireDeferredControls drops the deferred controls that have waited too long.
func (n *runtimeOwner) expireDeferredControls(now time.Time) {
	if len(n.state.DeferredControls) == 0 {
		return
	}
	if n.trimDeferredControls(now, "") == 0 {
		return
	}
	if err := n.save(); err != nil {
		slog.Warn("deferred pipeline controls not saved", slog.Any("error", err))
	}
}

// deferredControls returns the remembered facts about the deferred controls, brought in
// line with the state: a control that was added by another path is decoded once, one
// that is no longer deferred is forgotten, and one that cannot be decoded is dropped.
func (n *runtimeOwner) deferredControls() map[string]deferredControl {
	if n.deferredInfo == nil {
		n.deferredInfo = make(map[string]deferredControl, len(n.state.DeferredControls))
	}
	for id, body := range n.state.DeferredControls {
		if _, known := n.deferredInfo[id]; known {
			continue
		}
		envelope, err := runtimev1alpha1.DecodeEnvelope(body)
		if err != nil {
			delete(n.state.DeferredControls, id)
			continue
		}
		n.deferredInfo[id] = deferredControl{at: envelope.At.AsTime(), revision: envelope.Revision, size: len(body)}
	}
	for id := range n.deferredInfo {
		if _, deferred := n.state.DeferredControls[id]; !deferred {
			delete(n.deferredInfo, id)
		}
	}
	return n.deferredInfo
}

// trimDeferredControls drops the deferred controls that are too old, and then the
// oldest ones until what is left is within the limits, never the one named keep. It
// returns how many it dropped.
func (n *runtimeOwner) trimDeferredControls(now time.Time, keep string) (dropped int) {
	known := n.deferredControls()
	total := 0
	for id, control := range known {
		if id != keep && now.Sub(control.at) > maxDeferredControlAge {
			delete(n.state.DeferredControls, id)
			delete(known, id)
			dropped++
			continue
		}
		total += control.size
	}
	if len(known) > maxDeferredControls || total > maxDeferredControlBytes {
		oldest := make([]string, 0, len(known))
		for id := range known {
			oldest = append(oldest, id)
		}
		sort.Slice(oldest, func(i, j int) bool {
			a, b := known[oldest[i]], known[oldest[j]]
			if !a.at.Equal(b.at) {
				return a.at.Before(b.at)
			}
			return oldest[i] < oldest[j]
		})
		for _, id := range oldest {
			if len(known) <= maxDeferredControls && total <= maxDeferredControlBytes {
				break
			}
			if id == keep {
				continue
			}
			total -= known[id].size
			delete(n.state.DeferredControls, id)
			delete(known, id)
			dropped++
		}
	}
	n.logDroppedDeferredControls(now, dropped, len(known), total)
	return dropped
}

// logDroppedDeferredControls reports the deferred controls that were dropped, at most
// once a minute: a sender that keeps the store full drops one with every message it
// sends, and the log is not to be filled with it.
func (n *runtimeOwner) logDroppedDeferredControls(now time.Time, dropped, kept, bytes int) {
	n.deferredDropped += dropped
	if n.deferredDropped == 0 || now.Sub(n.deferredDropLogged) < time.Minute {
		return
	}
	slog.Warn("deferred pipeline controls dropped", slog.Int("count", n.deferredDropped), slog.Int("kept", kept), slog.Int("bytes", bytes))
	n.deferredDropped, n.deferredDropLogged = 0, now
}
