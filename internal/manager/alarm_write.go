package manager

import (
	"errors"
	"slices"

	"xdts.io/mysql/internal/manager/alarm"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// checkAlarmRule normalizes a rule and validates it against its pipeline and receivers.
func checkAlarmRule(s *runtimev1alpha1.Snapshot, rule *corev1alpha1.AlarmRule) error {
	alarm.Normalize(rule)
	return alarm.ValidateRule(rule, s.AlarmRules, s.Pipelines, s.NotificationReceivers)
}

// namedByRule reports whether a rule names the receiver.
func namedByRule(rules []*corev1alpha1.AlarmRule, name string) bool {
	return slices.ContainsFunc(rules, func(rule *corev1alpha1.AlarmRule) bool { return slices.Contains(alarm.Names(rule.Receiver), name) })
}

// checkNotificationReceiver validates edits and deletions. Omitted write-only credentials are
// retained only when both the name and kind are unchanged.
func checkNotificationReceiver(old, s *runtimev1alpha1.Snapshot, receiver *corev1alpha1.NotificationReceiver, id string) error {
	var previous *corev1alpha1.NotificationReceiver
	for _, candidate := range old.NotificationReceivers {
		if candidate.Id == id {
			previous = candidate
		}
	}
	if receiver == nil {
		if previous != nil && namedByRule(s.AlarmRules, previous.Name) {
			return errors.New("notification receiver is named by an alarm rule")
		}
		return nil
	}
	alarm.MergeCredentials(receiver, previous)
	alarm.Describe(receiver)
	if err := alarm.ValidateReceiver(receiver); err != nil {
		return err
	}
	for _, other := range s.NotificationReceivers {
		if other.Id != receiver.Id && other.Name == receiver.Name {
			return errors.New("notification receiver name is already in use")
		}
	}
	if previous != nil && previous.Name != receiver.Name && namedByRule(s.AlarmRules, previous.Name) {
		return errors.New("notification receiver is named by an alarm rule, so it cannot be renamed")
	}
	return nil
}
