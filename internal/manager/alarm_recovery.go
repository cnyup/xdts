package manager

import (
	"fmt"
	"log/slog"
	"time"

	"xdts.io/mysql/internal/manager/alarm"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// recoverPipelines schedules rule-driven restarts from committed checkpoints and records
// notifications for each outcome. Full sync blocks restarts. The result indicates whether the
// caller must commit the state.
func (m *Manager) recoverPipelines(restarts []*alarm.Restart, now time.Time) bool {
	var notices []*alarm.Notice
	for _, restart := range restarts {
		notice := &alarm.Notice{Rule: restart.Rule, Pipeline: restart.Pipeline, Value: restart.Value, At: now}
		if restart.Exhausted {
			notice.Text = fmt.Sprintf("%s；已自动重启管道 %d 次，达到上限，不再自动重启，请人工处理", restart.Text, restart.Attempt)
		} else {
			queued, reason := m.restartPipeline(restart.Pipeline)
			m.recoveries.Done(restart, queued > 0, now)
			if queued > 0 {
				notice.Text = fmt.Sprintf("%s；已自动重启管道（第 %d 次，最多 %d 次，涉及 %d 个节点）", restart.Text, restart.Attempt, restart.Rule.RecoveryLimit, queued)
				slog.Info("pipeline restarted by alarm rule", slog.String("rule_id", restart.Rule.Id), slog.String("pipeline_id", restart.Pipeline.Id), slog.Int("attempt", restart.Attempt), slog.Int("nodes", queued))
			} else {
				notice.Text = fmt.Sprintf("%s；没有自动重启管道：%s", restart.Text, reason)
				slog.Warn("pipeline restart by alarm rule not made", slog.String("rule_id", restart.Rule.Id), slog.String("pipeline_id", restart.Pipeline.Id), slog.String("reason", reason))
			}
		}
		notices = append(notices, notice)
	}
	return m.recordNotices(notices)
}

// restartPipeline tells each online node that runs a stage of the pipeline to restart it, and returns how many
// nodes it told. When it told none it says why. A node that is already restarting the pipeline is not told
// again.
func (m *Manager) restartPipeline(pipeline *corev1alpha1.Pipeline) (int, string) {
	snapshot := m.state.Snapshot
	pending := 0
	for _, command := range snapshot.Commands {
		if !isActiveCommand(command.Status) {
			continue
		}
		pending++
		if command.PipelineId == pipeline.Id && isFullSyncAction(command.Action) {
			return 0, "全量同步正在进行"
		}
		if command.PipelineId == pipeline.Id && isKeyAction(command.Action) {
			return 0, "按主键订正正在进行"
		}
	}
	if pending >= maxPendingCommands {
		return 0, "待完成的命令太多"
	}
	seen := make(map[string]bool)
	online, restarting, queued := 0, 0, 0
	for _, list := range [][]string{pipeline.SelectNodes, pipeline.ExtractNodes, pipeline.LoadNodes} {
		for _, id := range list {
			if seen[id] {
				continue
			}
			seen[id] = true
			if !m.nodeOnline(id) {
				continue
			}
			online++
			if m.restarting(id, pipeline.Id) {
				restarting++
				continue
			}
			if err := m.queueCommand(&runtimev1alpha1.Command{PipelineId: pipeline.Id, Action: "restart"}, id, "", snapshot.Revision); err != nil {
				slog.Error("pipeline restart command was not queued", slog.String("pipeline_id", pipeline.Id), slog.String("node_id", id), slog.Any("error", err))
				continue
			}
			queued++
		}
	}
	switch {
	case queued > 0:
		return queued, ""
	case online == 0:
		return 0, "管道的节点都不在线"
	case restarting > 0:
		return 0, "上一次重启还没有完成"
	}
	return 0, "重启命令没有排上队"
}

// nodeOnline reports whether the node is turned on and has been heard from lately.
func (m *Manager) nodeOnline(id string) bool {
	for _, node := range m.state.Snapshot.Nodes {
		if node.Id == id {
			return node.Enabled && node.Status == "ONLINE"
		}
	}
	return false
}

// restarting reports whether the node has a command that has yet to finish restarting the pipeline.
func (m *Manager) restarting(nodeID, pipelineID string) bool {
	for _, command := range m.state.Snapshot.Commands {
		if command.Action == "restart" && command.NodeId == nodeID && command.PipelineId == pipelineID && isActiveCommand(command.Status) {
			return true
		}
	}
	return false
}
