package manager

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"xdts.io/mysql/internal/manager/repository/mysql"
	"xdts.io/mysql/internal/manager/resources"
	"xdts.io/mysql/internal/store"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	historyQueryDefaultLimit = 100
	historyQueryMaxLimit     = 1000
	historyQueryTimeout      = 8 * time.Second
)

// historyStore is implemented by storage that keeps observation history. The
// history is kept permanently unless the configuration sets a retention, which
// bounds logs, alarms and metrics, see history_prune.go.
type historyStore interface {
	QueryHistory(context.Context, mysql.HistoryQuery) (mysql.HistoryPage, error)
}

// historyQueryRequest is the body of POST /api/<kind>/query.
type historyQueryRequest struct {
	From        string `json:"from"`
	To          string `json:"to"`
	NodeID      string `json:"node_id"`
	PipelineID  string `json:"pipeline_id"`
	BatchID     string `json:"batch_id"`
	ETLStage    string `json:"etl_stage"`
	Level       string `json:"level"`
	Status      string `json:"status"`
	Search      string `json:"search"`
	Limit       int    `json:"limit"`
	Offset      int    `json:"offset"`
	Cursor      string `json:"cursor"`
	Watermark   string `json:"watermark"`
	SummaryOnly bool   `json:"summary_only"`
	SkipSummary bool   `json:"skip_summary"`
}

// handleHistoryQuery validates the read against the current state and defers the query until after commit.
func (m *Manager) handleHistoryQuery(kind string, req *runtimev1alpha1.Request) *runtimev1alpha1.Response {
	if req.Method != http.MethodPost {
		return resources.Failure(http.StatusMethodNotAllowed, "method not allowed")
	}
	history, ok := m.store.(historyStore)
	if !ok {
		return resources.Failure(http.StatusNotImplemented, "history queries are not supported by this storage")
	}
	var body historyQueryRequest
	if len(req.Body) > 0 {
		if err := resources.DecodeStrict(req.Body, &body); err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error())
		}
	}
	from, err := parseHistoryTime(body.From)
	if err != nil {
		return resources.Failure(http.StatusBadRequest, "from must be an RFC3339 time")
	}
	to, err := parseHistoryTime(body.To)
	if err != nil {
		return resources.Failure(http.StatusBadRequest, "to must be an RFC3339 time")
	}
	if !from.IsZero() && !to.IsZero() && from.After(to) {
		return resources.Failure(http.StatusBadRequest, "from must not be after to")
	}
	if body.Limit == 0 {
		body.Limit = historyQueryDefaultLimit
	}
	if body.Limit < 0 || body.Limit > historyQueryMaxLimit || body.Offset < 0 || len(body.Search) > 256 {
		return resources.Failure(http.StatusBadRequest, "invalid paging or search")
	}
	status := body.Status
	if status == "" {
		status = body.Level
	}
	query := mysql.HistoryQuery{
		Kind: kind, From: from, To: to, NodeID: body.NodeID, PipelineID: body.PipelineID,
		Status: status, Search: body.Search, BatchID: body.BatchID, ETLStage: body.ETLStage, Limit: body.Limit, Offset: body.Offset,
		Cursor: body.Cursor, Watermark: body.Watermark, SummaryOnly: body.SummaryOnly, SkipSummary: body.SkipSummary,
	}
	if query.Validate() != nil {
		return resources.Failure(http.StatusBadRequest, "invalid history page or summary options")
	}
	return m.deferRead(func(ctx context.Context) *runtimev1alpha1.Response { return runHistoryQuery(ctx, history, query) })
}

// runHistoryQuery reads the requested page. It runs after the state transaction, with the
// values that were validated in it, and touches nothing of the owner.
func runHistoryQuery(ctx context.Context, history historyStore, query mysql.HistoryQuery) *runtimev1alpha1.Response {
	page, err := history.QueryHistory(ctx, query)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrOwnershipLost):
			return resources.Failure(http.StatusServiceUnavailable, "manager ownership was lost")
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			slog.Warn("history query timed out", slog.String("kind", query.Kind))
			return resources.Failure(http.StatusServiceUnavailable, "history query timed out")
		case ctx.Err() != nil:
			return resources.Failure(http.StatusServiceUnavailable, "manager is stopped")
		}
		slog.Error("history query failed", slog.String("kind", query.Kind))
		return resources.Failure(http.StatusServiceUnavailable, "history query failed")
	}
	return resources.Success(http.StatusOK, page)
}

// historyQueryKind reports the history kind a resource path queries.
func historyQueryKind(resource string) (string, bool) {
	kind, ok := strings.CutSuffix(resource, "/query")
	if !ok {
		return "", false
	}
	switch kind {
	case mysql.HistoryLogs, mysql.HistoryMetrics, mysql.HistoryAlarms, mysql.HistoryCommands, mysql.HistoryAudit:
		return kind, true
	}
	return "", false
}

func parseHistoryTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	instant, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || instant.Year() < 1000 || instant.Year() > 9999 {
		return time.Time{}, errors.New("invalid time")
	}
	return instant.UTC(), nil
}
