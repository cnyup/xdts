package consistency

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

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
			now := time.Now()
			lastRepair := timestamppb.New(now.Add(-time.Hour))
			repair := &telemetry.ConsistencyRepair{Upsert: true, DeleteExtra: true, CommandsLeft: 2}
			cycle := &telemetry.ConsistencyCycle{Repair: repair, Manual: tc.manual}
			problem := &telemetry.ConsistencyProblem{
				Status: Different, Partial: tc.partial,
				RepairAttempts: MaxRepairAttempts - 1, LastRepairAt: lastRepair,
			}
			unit := &runtime.VerifyUnit{SourceTables: []string{"shop.orders"}, KeyColumns: []string{"id"}, Repairable: true}
			said := &runtime.VerifyUnit{SourceOnly: 1, TargetOnly: 1, SourceOnlyKeys: []*runtime.KeyTuple{{Values: []string{"1"}}}, TargetOnlyKeys: []*runtime.KeyTuple{{Values: []string{"2"}}}}
			check := &core.ConsistencyCheck{RepairLimit: 10}
			planRepair(cycle, check, unit, said, problem, now)
			if len(repair.Commands) != tc.want || int(repair.CommandsLeft) != 2-tc.want || problem.Reason == "" {
				t.Fatalf("commands=%v remaining=%d reason=%q", repair.Commands, repair.CommandsLeft, problem.Reason)
			}
			if tc.partial {
				if problem.RepairAttempts != MaxRepairAttempts-1 || !problem.LastRepairAt.AsTime().Equal(lastRepair.AsTime()) {
					t.Fatalf("incomplete comparison updated repair attempts: attempts=%d last=%v", problem.RepairAttempts, problem.LastRepairAt)
				}
				problem.Partial = false
				planRepair(cycle, check, unit, said, problem, now.Add(time.Minute))
				if len(repair.Commands) != 2 || repair.CommandsLeft != 0 {
					t.Fatalf("complete retry could not plan repair: commands=%v remaining=%d reason=%q", repair.Commands, repair.CommandsLeft, problem.Reason)
				}
			}
		})
	}
}
