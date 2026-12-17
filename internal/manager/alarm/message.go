package alarm

import (
	"strings"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// KindAlarmNotification is the kind of the document that a webhook receives.
const KindAlarmNotification = "AlarmNotification"

// MaxMessageRunes bounds notification length in Unicode code points.
const MaxMessageRunes = 500

// Truncate cuts text to at most limit runes, and marks that it was cut.
func Truncate(text string, limit int) string {
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	return string(runes[:limit]) + "…"
}

// Text is the message that a group robot is sent for a notification.
func Text(spec *apiv1alpha1.AlarmNotificationSpec) string {
	var b strings.Builder
	if spec.Recovered {
		b.WriteString("【XDTS 告警恢复】")
	} else {
		b.WriteString("【XDTS 告警】")
	}
	if spec.ClusterName != "" {
		b.WriteString(spec.ClusterName + " ")
	}
	b.WriteString("管道 " + spec.PipelineName + "\n")
	b.WriteString("规则：" + spec.RuleName + "\n")
	b.WriteString("内容：" + spec.Message + "\n")
	if spec.At != nil {
		b.WriteString("时间：" + metav1.Time(spec.At).Local().Format("2006-01-02 15:04:05"))
	}
	return strings.TrimRight(b.String(), "\n")
}
