package engine

import (
	"slices"
	"testing"

	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestPairOrdering(t *testing.T) {
	e := &Engine{config: &runtime.PipelineConfig{Pairs: []*runtime.PairConfig{
		{Pair: &core.DataMediaPair{Id: "a", PullWeight: 2}},
		{Pair: &core.DataMediaPair{Id: "b", PushWeight: 2}},
	}}}
	if pair, ok := e.findPair("b"); !ok || pair != e.config.Pairs[1] {
		t.Fatal("mapping lookup failed")
	}
	if _, ok := e.findPair("absent"); ok {
		t.Fatal("unknown mapping accepted")
	}
	a, b, c, d := &data.RowEvent{PairId: "a"}, &data.RowEvent{PairId: "b"}, &data.RowEvent{PairId: "a"}, &data.RowEvent{PairId: "b", TransactionId: "next"}
	for _, tc := range []struct {
		name string
		pull bool
		want []*data.RowEvent
	}{
		{"pull", true, []*data.RowEvent{b, a, c, d}},
		{"push", false, []*data.RowEvent{a, c, b, d}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := []*data.RowEvent{a, b, c, d}
			got := e.orderRowsByWeight(input, tc.pull)
			if !slices.Equal(got, tc.want) || !slices.Equal(input, []*data.RowEvent{a, b, c, d}) {
				t.Fatalf("unexpected order: %v", got)
			}
		})
	}
}
