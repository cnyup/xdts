package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"xdts.io/mysql/internal/mesh"
	runtimepb "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Live views go through the same session and role checks as the console.
// No token is accepted in a URL.
func (s *handler) liveRead(r *http.Request, resource string) ([]byte, int) {
	cookie, err := r.Cookie("xdts_session")
	if err != nil || cookie.Value == "" {
		return nil, 401
	}
	origin := r.Header.Get("Origin")
	if origin != "" && origin != "http://"+r.Host && origin != "https://"+r.Host || r.Header.Get("Sec-Fetch-Site") == "cross-site" {
		return nil, 403
	}
	req := &runtimepb.Request{SessionId: cookie.Value, Resource: resource, Method: http.MethodGet, Body: []byte(`{"compact":true}`)}
	if resource == "transport" {
		req.Method = http.MethodPost
		req.Body = nil
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	response, err := s.dispatcher.AsyncCall(ctx, req)
	if err != nil || response == nil {
		return nil, 503
	}
	return response.Body, int(response.Status)
}

// Cache only the most recent immutable decoded view. Every listener still
// authenticates and receives its own authorized bytes before comparing them.
type liveSnapshot struct {
	body   []byte
	fields map[string]json.RawMessage
	id     [32]byte
}

func (s *handler) decodeLive(body []byte) *liveSnapshot {
	if cached := s.liveView.Load(); cached != nil && bytes.Equal(body, cached.body) {
		return cached
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil || fields == nil {
		return nil
	}
	// Keep uint64 revisions exact in JavaScript.
	if v := fields["revision"]; len(v) > 0 && v[0] != '"' {
		fields["revision"], _ = json.Marshal(string(v))
	}
	view := &liveSnapshot{body: bytes.Clone(body), fields: fields, id: sha256.Sum256(body)}
	s.liveView.Store(view)
	return view
}

func (s *handler) events(w http.ResponseWriter, r *http.Request) {
	select {
	case s.listeners <- struct{}{}:
		defer func() { <-s.listeners }()
	default:
		w.WriteHeader(429)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	ctrl := http.NewResponseController(w)
	tick := time.NewTicker(3 * time.Second)
	defer tick.Stop()
	var previous map[string]json.RawMessage
	for {
		body, status := s.liveRead(r, "snapshot")
		if status != 200 {
			if previous == nil {
				w.WriteHeader(status)
			}
			return
		}
		view := s.decodeLive(body)
		if view == nil {
			if previous == nil {
				w.WriteHeader(500)
			}
			return
		}
		current := view.fields
		changes := map[string]json.RawMessage{}
		for k, v := range current {
			if !bytes.Equal(previous[k], v) {
				changes[k] = v
			}
		}
		for k := range previous {
			if _, ok := current[k]; !ok {
				changes[k] = json.RawMessage("null")
			}
		}
		_ = ctrl.SetWriteDeadline(time.Now().Add(8 * time.Second))
		if previous == nil {
			w.Header().Set("Content-Type", "text/event-stream")
			if _, err := fmt.Fprint(w, "retry: 3000\n\n"); err != nil {
				return
			}
		}
		if len(changes) > 0 || previous == nil {
			payload, err := json.Marshal(changes)
			if err != nil {
				return
			}
			id := view.id
			if _, err = fmt.Fprintf(w, "id: %x\ndata: %s\n\n", id[:12], payload); err != nil {
				return
			}
		} else if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil {
			return
		}
		if ctrl.Flush() != nil {
			return
		}
		previous = current
		select {
		case <-tick.C:
		case <-s.config.Done:
			return
		case <-r.Context().Done():
			return
		}
	}
}

func (s *handler) metrics(w http.ResponseWriter, r *http.Request) {
	body, status := s.liveRead(r, "snapshot")
	if status != 200 {
		w.WriteHeader(status)
		return
	}
	var v runtimepb.Snapshot
	if err := json.Unmarshal(body, &v); err != nil {
		w.WriteHeader(500)
		return
	}
	var text strings.Builder
	fmt.Fprintf(&text, "xdts_nodes %d\nxdts_pipelines %d\n", len(v.Nodes), len(v.Pipelines))
	for _, p := range v.Pipelines {
		fmt.Fprintf(&text, "xdts_write_qps_limit{pipeline_id=%q} %d\nxdts_event_rate_limit{pipeline_id=%q} %d\n", p.Id, p.Parameters.GetMaxWriteQps(), p.Id, p.Parameters.GetMaxEventsPerSecond())
	}
	for _, m := range v.Metrics {
		labels := "{node_id=" + strconv.Quote(m.NodeId) + ",pipeline_id=" + strconv.Quote(m.PipelineId) + ",stage=" + strconv.Quote(m.Stage) + "}"
		if m.HasPositionGap {
			fmt.Fprintf(&text, "xdts_position_gap_transactions%s %d\n", labels, m.PositionGap)
		}
		if m.HasQueueDelay {
			fmt.Fprintf(&text, "xdts_queue_delay_milliseconds%s %d\n", labels, m.QueueDelayMs)
		}
		if m.HasApplyDelay {
			fmt.Fprintf(&text, "xdts_apply_delay_milliseconds%s %d\n", labels, m.ApplyDelayMs)
		}
		fmt.Fprintf(&text, "xdts_loop_filtered_last_batch%s %d\n", labels, m.LoopFiltered)
	}
	for _, c := range v.Commands {
		if c.FullSync != nil {
			fmt.Fprintf(&text, "xdts_fullsync_rows{pipeline_id=%q,command_id=%q} %d\nxdts_fullsync_batches{pipeline_id=%q,command_id=%q} %d\n", c.PipelineId, c.Id, c.FullSync.ScannedRows, c.PipelineId, c.Id, c.FullSync.TotalBatches)
		}
	}
	if raw, code := s.liveRead(r, "transport"); code == 200 {
		var routes mesh.Status
		if json.Unmarshal(raw, &routes) == nil {
			pool := routes.Relay
			fmt.Fprintf(&text, "xdts_relay_active %d\nxdts_relay_capacity %d\nxdts_relay_forwarded_bytes_total %d\nxdts_relay_rejected_total{reason=\"capacity\"} %d\nxdts_relay_rejected_total{reason=\"not_found\"} %d\n", pool.Active, pool.Capacity, pool.Bytes, pool.Refused, pool.Missing)
			fmt.Fprintf(&text, "xdts_dials_total{transport=\"direct\"} %d\nxdts_dials_total{transport=\"relay\"} %d\n", routes.DirectDials, routes.RelayDials)
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = fmt.Fprint(w, text.String())
}
