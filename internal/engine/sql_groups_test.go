package engine

import (
	"slices"
	"testing"

	data "xdts.io/mysql/proto/data/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func TestContiguousSQLGroups(t *testing.T) {
	insert := func(table, column string) *data.RowEvent {
		return &data.RowEvent{Schema: "test", Table: table, Kind: "insert", After: map[string]*value.SQLValue{column: nil}}
	}
	a, b, c := insert("a", "id"), insert("b", "id"), insert("b", "name")
	u := &data.RowEvent{Kind: "update"}
	for _, tc := range []struct {
		name string
		rows []*data.RowEvent
		size int
		want []int
	}{
		{"mixed", []*data.RowEvent{a, a, u, a, a}, 50, []int{2, 3, 5}},
		{"table and columns", []*data.RowEvent{a, b, b, c, c}, 50, []int{1, 3, 5}},
		{"batch bound", []*data.RowEvent{a, a, a}, 2, []int{2, 3}},
		{"non inserts", []*data.RowEvent{u, u, a}, 50, []int{2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []int
			for i := 0; i < len(tc.rows); {
				end := groupEnd(tc.rows, i, tc.size)
				if end <= i {
					t.Fatal("group did not advance")
				}
				got = append(got, end)
				i = end
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ends %v, want %v", got, tc.want)
			}
		})
	}
}
