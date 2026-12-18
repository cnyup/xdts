package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"xdts.io/mysql/internal/engine"
	data "xdts.io/mysql/proto/data/v1alpha1"
	telemetry "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// Extract is the common entry point for incremental, snapshot, buffered and
// key-repair batches. Replayed, already extracted batches bypass the processor.
func Extract(ctx context.Context, processor interface {
	ExtractBatch(context.Context, *data.DataBatch) (*data.DataBatch, *telemetry.Metric, error)
}, batch *data.DataBatch) (*data.DataBatch, *telemetry.Metric, error) {
	start := time.Now()
	Trace(ctx, batch, "extract", "started", start, 1, nil, nil)
	out, metric, err := processor.ExtractBatch(ctx, batch)
	if err == nil && out == nil {
		err = errors.New("extract processor returned an empty batch")
	}
	Trace(ctx, batch, "extract", "completed", start, 1, metric, err)
	return out, metric, err
}

// Trace logs one batch boundary. The CLI binds node_id and fans this out to
// the local sink and the bounded report mailbox. Never serialize a row, a SQL
// statement, an error message, or the pipeline configuration here.
func Trace(ctx context.Context, batch *data.DataBatch, stage, outcome string, start time.Time, attempt int, metric *telemetry.Metric, err error) {
	level := slog.LevelInfo
	if err != nil {
		level, outcome = slog.LevelWarn, "failed"
	} else if outcome == "started" {
		level = slog.LevelDebug
	}
	if !slog.Default().Enabled(ctx, level) {
		return
	}
	attrs := []slog.Attr{
		slog.String("component", "etl"),
		slog.String("pipeline_id", batch.GetPipelineId()),
		slog.String("batch_id", batch.GetId()),
		slog.String("stage", stage),
		slog.String("outcome", outcome),
		slog.Int("input_events", len(batch.GetEvents())),
	}
	if id := batch.GetFullSyncId(); id != "" {
		attrs = append(attrs, slog.String("command_id", id))
	}
	if sequence := batch.GetWindowSequence(); sequence != 0 {
		attrs = append(attrs, slog.Uint64("window_sequence", sequence), slog.Uint64("generation", batch.GetGeneration()))
	}
	if attempt > 0 {
		attrs = append(attrs, slog.Int("attempt", attempt))
	}
	if !start.IsZero() && outcome != "started" {
		attrs = append(attrs, slog.Int64("elapsed_us", time.Since(start).Microseconds()))
	}
	if pos := batch.GetPosition(); pos != nil {
		if pos.File != "" && len(pos.File) <= 255 {
			attrs = append(attrs, slog.String("binlog_file", pos.File), slog.Uint64("binlog_pos", uint64(pos.Offset)))
		}
		// Large GTID sets must not push the entire record past the mailbox limit.
		if len(pos.Gtid) > 512 {
			attrs = append(attrs, slog.Int("gtid_set_bytes", len(pos.Gtid)))
		} else if pos.Gtid != "" {
			attrs = append(attrs, slog.String("gtid_set", pos.Gtid))
		}
	}
	if err != nil {
		attrs = append(attrs, slog.String("error_code", string(engine.Classify(err))))
	} else if metric != nil {
		attrs = append(attrs, slog.Int64("skipped", metric.Skipped), slog.Int64("bytes", metric.Bytes))
		switch stage {
		case "extract":
			attrs = append(attrs, slog.Int64("output_events", metric.Extracted), slog.Uint64("loop_filtered", metric.LoopFiltered))
		case "transform":
			attrs = append(attrs, slog.Int64("output_events", metric.Transformed))
		case "load":
			attrs = append(attrs, slog.Int64("output_events", metric.Loaded), slog.Bool("dry_run", metric.Stage == "dry-run"))
			if metric.HasQueueDelay {
				attrs = append(attrs, slog.Int64("queue_delay_ms", metric.QueueDelayMs))
			}
			if metric.HasApplyDelay {
				attrs = append(attrs, slog.Int64("apply_delay_ms", metric.ApplyDelayMs))
			}
		}
	}
	slog.LogAttrs(ctx, level, "ETL batch", attrs...)
}
