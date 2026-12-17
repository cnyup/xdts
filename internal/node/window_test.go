package node

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

type testBus struct {
	transport.Bus
	subscribe func(context.Context) error
}

func (b *testBus) Subscribe(ctx context.Context, _ string, _ []string, _ transport.Delivery) error {
	return b.subscribe(ctx)
}
func (*testBus) Publish(context.Context, string, []byte) error            { return nil }
func (*testBus) PublishReports(context.Context, []transport.Report) error { return nil }
func (*testBus) ReplayReports(context.Context) (bool, error)              { return false, nil }

func bootstrap() *core.NodeBootstrap {
	return &core.NodeBootstrap{Id: "source", MessageKey: "test-node-message-key", HeartbeatInterval: proto.String("1s")}
}

func pipelineConfig() *runtime.PipelineConfig {
	p := &core.Pipeline{Id: "orders", SelectNodes: []string{"source"}, ExtractNodes: []string{"source"}, LoadNodes: []string{"target"}, SourceId: "src", TargetId: "dst", MappingIds: []string{"map1"}, Parameters: &core.PipelineParameters{Parallelism: 2, SelectorMode: "BINLOG", ConflictPolicy: "UPSERT", BatchSize: 2, ServerId: 7203}}
	pair := &runtime.PairConfig{Source: &core.DataSource{Id: "src", NodeId: "source"}, Target: &core.DataSource{Id: "dst", NodeId: "target"}, Pair: &core.DataMediaPair{Id: "r1", SourceTable: &core.TableConfig{Schema: "shop", Name: "orders"}, TargetTable: &core.TableConfig{Schema: "copy_shop", Name: "orders"}}}
	return &runtime.PipelineConfig{Pipeline: p, Channel: &core.Channel{Status: "START", SyncMode: "ROW"}, Pairs: []*runtime.PairConfig{pair}, Token: "test-pipeline-token"}
}

func testStorage(t *testing.T) *store.SQLite {
	t.Helper()
	db, err := store.NewSQLite(filepath.Join(t.TempDir(), "node.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestWindowRecoversAndLoadsOnlyCommittedPrefix(t *testing.T) {
	db := testStorage(t)
	restore := func() *runtimeOwner {
		t.Helper()
		n, err := newRuntimeOwner(bootstrap(), db, &testBus{})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	n := restore()
	pc := pipelineConfig()
	const pipeline = "orders"
	n.state.Config = &runtime.RuntimeConfig{NodeId: "source", Revision: 1, Pipelines: []*runtime.PipelineConfig{pc}}
	control := &runtime.PipelineControl{PipelineId: pipeline, Generation: 1, Leadership: "leader", SourceId: "src", Initialized: true, Position: &core.Position{File: "bin.000001", Offset: 4}}
	n.state.Controls[pipeline] = control.DeepCopy()
	first := &data.DataBatch{Id: "first", Stage: "extract", PipelineId: pipeline, Position: &core.Position{File: "bin.000001", Offset: 10}}
	second := &data.DataBatch{Id: "second", Stage: "extract", PipelineId: pipeline, Position: &core.Position{File: "bin.000001", Offset: 20}}
	admit := func(b *data.DataBatch, kind string) {
		t.Helper()
		result := n.startWindowBatch(requestMessage{kind: kind, batch: b, revision: 1, control: control, reply: make(chan responseMessage, 1)}.owned())
		if result.err != nil {
			t.Fatal(result.err)
		}
	}
	receive := func(kind string, payload proto.Message) error {
		env, err := runtime.NewEnvelope(kind, "target", pipeline, 1, payload)
		if err != nil {
			return err
		}
		if err := env.Sign(pc.Token); err != nil {
			return err
		}
		return n.handleEnvelope(t.Context(), env)
	}
	checkLoads := func(want ...string) {
		t.Helper()
		var loads []string
		for _, job := range n.state.Outbox {
			env, err := runtime.DecodeEnvelope(job.Body)
			if err != nil {
				t.Fatal(err)
			}
			if env.GetData().GetStage() == "load" {
				loads = append(loads, env.GetData().Id)
			}
		}
		if !slices.Equal(loads, want) {
			t.Fatalf("load publications %v, want %v", loads, want)
		}
	}
	ready := func(b *data.DataBatch) {
		t.Helper()
		out := b.DeepCopy()
		out.Stage = "transform"
		admit(out, "window-outbound")
		out.Stage, out.Revision, out.Windowed, out.Origin, out.Generation, out.Leadership = "ready", 1, true, "source", 1, "leader"
		if err := receive(runtime.KindData, out); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(b *data.DataBatch) error {
		c := control.DeepCopy()
		c.Kind, c.Id, c.BatchId, c.Position = "COMMIT", "ack-"+b.Id, b.Id, b.Position
		return receive(runtime.KindControl, c)
	}
	admit(first, "window-reserve")
	admit(second, "window-reserve")
	ready(second)
	checkLoads()
	n = restore()
	entries := n.state.Windows[pipeline]
	if len(entries) != 2 || entries[0].Batch.Stage != "extract" || entries[1].Batch.Stage != "transform" || len(entries[1].Prepared) == 0 {
		t.Fatal("restart lost stage, order or prepared result")
	}
	if err := commit(first); !transport.IsPermanent(err) {
		t.Fatal("accepted commit before extraction or load")
	}
	if err := commit(second); err == nil {
		t.Fatal("accepted out-of-order commit")
	}
	if n.state.Controls[pipeline].Position.Offset != 4 {
		t.Fatal("checkpoint advanced before head")
	}
	ready(first)
	checkLoads("first")
	wrong := first.DeepCopy()
	wrong.Position.Offset++
	if err := commit(wrong); !transport.IsPermanent(err) {
		t.Fatal("accepted commit with a different source position")
	}
	if err := commit(first); err != nil {
		t.Fatal(err)
	}
	n = restore()
	checkLoads("second")
	if n.state.Controls[pipeline].Position.Offset != 10 || n.state.Pending[pipeline].Id != "second" {
		t.Fatal("checkpoint or next head not durable")
	}
	if err := commit(second); err != nil {
		t.Fatal(err)
	}
	n = restore()
	checkLoads()
	if n.state.Controls[pipeline].Position.Offset != 20 || n.state.Pending[pipeline] != nil || len(n.state.Windows[pipeline]) != 0 {
		t.Fatal("ordered window did not drain")
	}
}

func TestNodeRunJoinsStartupAndShutdown(t *testing.T) {
	for _, block := range []bool{true, false} {
		t.Run(map[bool]string{true: "blocked", false: "ready"}[block], func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			registered := make(chan struct{})
			bus := &testBus{subscribe: func(ctx context.Context) error {
				close(registered)
				if block {
					<-ctx.Done()
				}
				return ctx.Err()
			}}
			node, err := New(bootstrap(), testStorage(t), bus)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- node.Run(ctx) }()
			wait := node.Ready()
			if block {
				wait = registered
			}
			select {
			case <-wait:
			case err := <-done:
				t.Fatalf("node stopped during startup: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("startup hung")
			}
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("node did not join workers")
			}
			if block {
				select {
				case <-node.Ready():
					t.Fatal("marked ready before subscription")
				default:
				}
			}
		})
	}
}
