package consistency

import (
	"testing"
	"time"

	core "xdts.io/mysql/proto/core/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetry "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func TestRepairRequiresCompleteEvidence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		manual  bool
		partial bool
		want    int
	}{
		{"automatic partial", false, true, 0},
		{"manual partial", true, true, 0},
		{"automatic complete", false, false, 2},
		{"manual complete", true, false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repair := &telemetry.ConsistencyRepair{Upsert: true, DeleteExtra: true, CommandsLeft: 2}
			cycle := &telemetry.ConsistencyCycle{Repair: repair, Manual: tc.manual}
			problem := &telemetry.ConsistencyProblem{Status: Different, Partial: tc.partial}
			unit := &runtime.VerifyUnit{SourceTables: []string{"shop.orders"}, KeyColumns: []string{"id"}, Repairable: true}
			said := &runtime.VerifyUnit{SourceOnly: 1, TargetOnly: 1, SourceOnlyKeys: []*runtime.KeyTuple{{Values: []string{"1"}}}, TargetOnlyKeys: []*runtime.KeyTuple{{Values: []string{"2"}}}}
			planRepair(cycle, &core.ConsistencyCheck{RepairLimit: 10}, unit, said, problem, time.Now())
			if len(repair.Commands) != tc.want || int(repair.CommandsLeft) != 2-tc.want || problem.Reason == "" {
				t.Fatalf("commands=%v remaining=%d reason=%q", repair.Commands, repair.CommandsLeft, problem.Reason)
			}
		})
	}
}
