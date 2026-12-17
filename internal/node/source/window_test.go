package source

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetry "xdts.io/mysql/proto/telemetry/v1alpha1"
)

type testExtractor struct {
	Processor
	extract func(context.Context, *data.DataBatch) error
	closed  *atomic.Int32
}

func (e *testExtractor) Close() error {
	e.closed.Add(1)
	return nil
}

func (e *testExtractor) ExtractBatch(ctx context.Context, b *data.DataBatch) (*data.DataBatch, *telemetry.Metric, error) {
	return b, &telemetry.Metric{PipelineId: b.PipelineId}, e.extract(ctx, b)
}

func windowConfig() *runtime.PipelineConfig {
	return &runtime.PipelineConfig{Pipeline: &core.Pipeline{Id: "p", Parameters: &core.PipelineParameters{Parallelism: 2}}, Channel: &core.Channel{Status: "START"}}
}

func TestExtractOverlapsAndCommitsInSourceOrder(t *testing.T) {
	parent, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, fail := context.WithCancelCause(parent)
	defer fail(nil)
	var created, closed atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	second := make(chan struct{})
	var selected, committed []string
	cfg := Config{Pipeline: windowConfig(), Factory: func(pc *runtime.PipelineConfig) (Processor, error) {
		created.Add(1)
		return &testExtractor{closed: &closed, extract: func(ctx context.Context, b *data.DataBatch) error {
			if b.Id == "first" {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}}, nil
	}}
	cb := Callbacks{
		Reserve: func(ctx context.Context, b *data.DataBatch, _ uint64, _ *runtime.PipelineControl) error {
			selected = append(selected, b.Id)
			return nil
		},
		Enqueue: func(ctx context.Context, b *data.DataBatch, _ uint64, _ *runtime.PipelineControl) (func(context.Context) error, error) {
			if b.Stage != "transform" {
				return nil, errors.New("wrong stage")
			}
			if b.Id == "second" {
				close(second)
			}
			return func(context.Context) error { return nil }, nil
		},
	}
	w := NewWindow(ctx, fail, cfg, cb, nil, func(_ context.Context, _ Processor, b *data.DataBatch, m *telemetry.Metric) error {
		if b.Id == "first" && m.LoopFiltered != 3 {
			return errors.New("lost select counters")
		}
		return nil
	})
	defer w.Close()
	submit := func(id string) {
		t.Helper()
		if err := w.Submit(ctx, &data.DataBatch{Id: id}, 3, func(context.Context) error { committed = append(committed, id); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	submit("first")
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(context.Cause(ctx))
	}
	submit("second")
	submit("second")
	select {
	case <-second:
	case <-ctx.Done():
		t.Fatal("second never reached transform while first was blocked", context.Cause(ctx))
	}
	close(release)
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	w.Close()
	if !slices.Equal(selected, []string{"first", "second"}) || !slices.Equal(committed, selected) || created.Load() != 2 || closed.Load() != 2 {
		t.Fatalf("selected %v committed %v processors %d/%d", selected, committed, created.Load(), closed.Load())
	}
}

func TestExtractBarriersAndReplay(t *testing.T) {
	for _, tc := range []struct {
		name, kind string
		limit      int
	}{{"ddl", "ddl", 0}, {"bytes", "insert", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			parent, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			ctx, fail := context.WithCancelCause(parent)
			defer fail(nil)
			var closed, extracted atomic.Int32
			var cursor int
			cfg := Config{Pipeline: windowConfig(), InflightBytes: tc.limit, Factory: func(*runtime.PipelineConfig) (Processor, error) {
				return &testExtractor{closed: &closed, extract: func(context.Context, *data.DataBatch) error { extracted.Add(1); return nil }}, nil
			}}
			cb := Callbacks{
				Reserve: func(_ context.Context, b *data.DataBatch, _ uint64, _ *runtime.PipelineControl) error {
					if b.Id == "next" && cursor != 1 {
						return errors.New("admitted before previous commit")
					}
					return nil
				},
				Enqueue: func(context.Context, *data.DataBatch, uint64, *runtime.PipelineControl) (func(context.Context) error, error) {
					return func(context.Context) error { return nil }, nil
				},
			}
			w := NewWindow(ctx, fail, cfg, cb, nil, func(context.Context, Processor, *data.DataBatch, *telemetry.Metric) error { return nil })
			defer w.Close()
			commit := func(context.Context) error { cursor++; return nil }
			if err := w.Submit(ctx, &data.DataBatch{Id: "retained", Stage: "transform"}, 0, commit); err != nil {
				t.Fatal(err)
			}
			if err := w.Submit(ctx, &data.DataBatch{Id: "next", Events: []*data.RowEvent{{Kind: tc.kind}}}, 0, commit); err != nil {
				t.Fatal(err)
			}
			if tc.kind == "ddl" && cursor != 2 {
				t.Fatal("DDL did not wait for commit")
			}
			if err := w.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if extracted.Load() != 1 || cursor != 2 {
				t.Fatalf("extract calls %d cursor %d", extracted.Load(), cursor)
			}
		})
	}
}

type idleReader struct{ testExtractor }

func (*idleReader) SetReplayWindow(string) error { return nil }

func (*idleReader) RunSourceWithPending(ctx context.Context, _ *core.Position, _ *data.DataBatch, emit func(context.Context, *data.DataBatch) error) error {
	if err := emit(ctx, &data.DataBatch{Id: "one", PipelineId: "p"}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

type testLease struct{ transport.Lease }

func TestIdleSelectCancellation(t *testing.T) {
	for _, stage := range []string{"extract", "commit", "stop-reading"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var committed atomic.Bool
			readCtx, stopReading := context.WithCancel(ctx)
			defer stopReading()
			expected := errors.New("injected error")
			if stage == "stop-reading" {
				expected = nil
			}
			var created, closed atomic.Int32
			control := &runtime.PipelineControl{Initialized: true, Position: &core.Position{File: "bin.000001", Offset: 4}}
			view := worker.View{Control: control, Pending: &data.DataBatch{}}
			w := Worker{config: windowConfig(), readContext: readCtx, factory: func(*runtime.PipelineConfig) (Processor, error) {
				e := testExtractor{closed: &closed, extract: func(context.Context, *data.DataBatch) error {
					if stage == "extract" {
						return expected
					}
					return nil
				}}
				if created.Add(1) == 1 {
					return &idleReader{e}, nil
				}
				return &e, nil
			}, callbacks: Callbacks{
				Lookup: func(context.Context, string, uint64) (worker.View, error) { return view, nil },
				Barrier: func(context.Context, *runtime.PipelineConfig, uint64, transport.Lease) (worker.View, error) {
					return view, nil
				},
				Claim: func(context.Context, *runtime.PipelineConfig, uint64, transport.Lease, *core.Position, uint64) (*runtime.PipelineControl, error) {
					return control, nil
				},
				Telemetry: func(context.Context, worker.Telemetry) error { return nil },
				Reserve: func(context.Context, *data.DataBatch, uint64, *runtime.PipelineControl) error {
					if stage == "stop-reading" {
						stopReading()
					}
					return nil
				},
				Enqueue: func(context.Context, *data.DataBatch, uint64, *runtime.PipelineControl) (func(context.Context) error, error) {
					return func(ctx context.Context) error {
						if err := ctx.Err(); err != nil {
							return err
						}
						committed.Store(true)
						return expected
					}, nil
				},
			}}
			if err := w.runSelected(ctx, testLease{}); !errors.Is(err, expected) {
				t.Fatalf("got %v", err)
			}
			if stage == "stop-reading" && !committed.Load() {
				t.Fatal("stopped reading without draining admitted batch")
			}
			if closed.Load() != 2 {
				t.Fatalf("closed %d processors", closed.Load())
			}
		})
	}
}

func TestRawReservationUsesOriginalRevision(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	raw := &data.DataBatch{Id: "reserved", PipelineId: "p", Revision: 3, Stage: "extract", Windowed: true}
	original := windowConfig()
	original.Token = "archive"
	var closed, extracted atomic.Int32
	factory := func(pc *runtime.PipelineConfig) (Processor, error) {
		if pc.Token != original.Token {
			return nil, errors.New("replayed using the new configuration")
		}
		pc.Token = ""
		return &testExtractor{closed: &closed, extract: func(context.Context, *data.DataBatch) error {
			extracted.Add(1)
			return nil
		}}, nil
	}
	callbacks := Callbacks{
		Lookup: func(_ context.Context, pipeline string, revision uint64) (worker.View, error) {
			if pipeline != raw.PipelineId || revision != raw.Revision {
				return worker.View{}, errors.New("unexpected revision")
			}
			return worker.View{Config: original}, nil
		},
		Reserve: func(context.Context, *data.DataBatch, uint64, *runtime.PipelineControl) error { return nil },
		Enqueue: func(_ context.Context, batch *data.DataBatch, revision uint64, _ *runtime.PipelineControl) (func(context.Context) error, error) {
			if batch.Revision != 3 || revision != 4 {
				return nil, errors.New("wrong batch or owner revision")
			}
			return func(context.Context) error { return nil }, nil
		},
		Telemetry: func(context.Context, worker.Telemetry) error { return nil },
	}
	cfg := Config{Pipeline: windowConfig(), Revision: 4, Factory: factory}
	w := NewWindow(ctx, fail, cfg, callbacks, nil, func(context.Context, Processor, *data.DataBatch, *telemetry.Metric) error { return nil })
	defer w.Close()
	if err := w.Submit(ctx, raw, 0, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	// A STOP or PAUSE drains retained batches through the serial path.
	serial := Worker{revision: 4, factory: factory, callbacks: callbacks}
	if _, err := serial.extract(ctx, nil, raw, nil); err != nil {
		t.Fatal(err)
	}
	if original.Token != "archive" || closed.Load() != 2 || extracted.Load() != 2 {
		t.Fatal("archive was mutated, skipped or kept open")
	}
}
