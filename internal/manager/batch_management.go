package manager

import (
	"slices"
	"time"

	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func (m *Manager) addManagementAudit(req *runtimev1alpha1.Request, action string) {
	m.state.Snapshot.Audit = boundedAppend(m.state.Snapshot.Audit, &telemetryv1alpha1.AuditRecord{Id: metav1.NewID(), UserId: req.UserId, Action: action, Resource: req.Resource + "/" + req.Id, At: metav1.Timestamp(time.Now().UTC())}, 1000)
}

func sameNodeSet(left, right []string) bool {
	a, b := append([]string(nil), left...), append([]string(nil), right...)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(slices.Compact(a), slices.Compact(b))
}
