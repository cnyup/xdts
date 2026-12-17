package alarm

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"
	"time"

	"xdts.io/mysql/internal/manager/consistency"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// SampleWindow is how far back what a pipeline reported still counts as news of it. A rule that
	// finds nothing newer says nothing: it neither fires nor recovers.
	SampleWindow = 2 * time.Minute
	// statusWindow is how old the report of the select stage can be for its position to be believed.
	statusWindow = 2 * time.Minute
)

// Notice is something that the state of the system calls for the Manager to say.
type Notice struct {
	Rule     *corev1alpha1.AlarmRule
	Pipeline *corev1alpha1.Pipeline
	// Recovered is true for the notice that a condition has gone, and false for one that it holds.
	Recovered bool
	Value     float64
	Text      string
	At        time.Time
}

// Engine decides what to say. It keeps nothing: what a rule has said is read from the events of the
// snapshot, so two Managers that read the same snapshot decide the same.
type Engine struct {
	// Location is the time zone of the periods that rules are active in. Nil is the local one.
	Location *time.Location
}

// verdict captures a single evaluation of an alarm rule.
type verdict struct {
	// known is false when there was nothing to find it in: no report that is new enough.
	known  bool
	active bool
	value  float64
	text   string
}

// last records the latest firing or recovery event for a rule.
type last struct {
	firing bool
	at     time.Time
}

func (e *Engine) location() *time.Location {
	if e.Location != nil {
		return e.Location
	}
	return time.Local
}

// active reports whether a rule is to be looked at: it is enabled, it is a rule of a pipeline that
// there is, and the time of day is one that it is active in.
func (e *Engine) active(rule *corev1alpha1.AlarmRule, now time.Time) bool {
	if !rule.Enabled {
		return false
	}
	periods, err := ParsePeriods(rule.Periods)
	return err == nil && Within(periods, now.In(e.location()))
}

// Evaluate emits state-based alarms, repeats and recoveries. Stopped channels clear their
// alarms. EXCEPTION rules run when reports arrive.
func (e *Engine) Evaluate(snapshot *runtimev1alpha1.Snapshot, now time.Time) []*Notice {
	return e.evaluate(snapshot, "", now)
}

// EvaluatePipeline returns what the rules of one pipeline say at now, as Evaluate does for all of them. The
// Manager asks for it when a node reports a metric of the pipeline. The metrics that it keeps are the last
// ones that were reported, by all of its pipelines, and a Manager that is busy turns them over faster than
// it evaluates: a delay that was reported would be gone before it was looked at.
func (e *Engine) EvaluatePipeline(snapshot *runtimev1alpha1.Snapshot, pipelineID string, now time.Time) []*Notice {
	if pipelineID == "" {
		return nil
	}
	return e.evaluate(snapshot, pipelineID, now)
}

// evaluate looks at the rules of the pipeline, or at all of them for a pipeline that is not named.
func (e *Engine) evaluate(snapshot *runtimev1alpha1.Snapshot, pipelineID string, now time.Time) []*Notice {
	var rules []*corev1alpha1.AlarmRule
	for _, rule := range snapshot.AlarmRules {
		if rule.MonitorName != Exception && (pipelineID == "" || rule.PipelineId == pipelineID) {
			rules = append(rules, rule)
		}
	}
	if len(rules) == 0 {
		return nil
	}
	v := newView(snapshot, now)
	previous := lastEvents(snapshot.Alarms)
	var notices []*Notice
	for _, rule := range rules {
		pipeline := v.pipelines[rule.PipelineId]
		if pipeline == nil || !e.active(rule, now) {
			continue
		}
		found := v.find(rule, pipeline)
		before := previous[rule.Id]
		var recovered bool
		switch {
		case !found.known:
			continue
		case found.active && !before.firing, found.active && repeat(rule, before.at, now):
		case !found.active && before.firing:
			recovered = true
		default:
			continue
		}
		notices = append(notices, &Notice{Rule: rule, Pipeline: pipeline, Recovered: recovered, Value: found.value, Text: found.text, At: now})
	}
	return notices
}

// Exception returns what the EXCEPTION rules of a pipeline say about an error that a node reported. A
// rule that has said something less than its interval ago says nothing: what it would say is the same
// thing about another error.
func (e *Engine) Exception(snapshot *runtimev1alpha1.Snapshot, pipelineID, text string, now time.Time) []*Notice {
	var pipeline *corev1alpha1.Pipeline
	for _, candidate := range snapshot.Pipelines {
		if candidate.Id == pipelineID {
			pipeline = candidate
		}
	}
	if pipeline == nil {
		return nil
	}
	var previous map[string]last
	var notices []*Notice
	for _, rule := range snapshot.AlarmRules {
		if rule.MonitorName != Exception || rule.PipelineId != pipelineID || !e.active(rule, now) {
			continue
		}
		words, err := ParseKeywords(rule.Match)
		if err != nil || !Matches(words, text) {
			continue
		}
		if previous == nil {
			previous = lastEvents(snapshot.Alarms)
		}
		if before, found := previous[rule.Id]; found && !repeat(rule, before.at, now) {
			continue
		}
		notices = append(notices, &Notice{Rule: rule, Pipeline: pipeline, Text: text, At: now})
	}
	return notices
}

// view is the snapshot, indexed for one evaluation.
type view struct {
	snapshot  *runtimev1alpha1.Snapshot
	now       time.Time
	pipelines map[string]*corev1alpha1.Pipeline
	channels  map[string]*corev1alpha1.Channel
	nodes     map[string]*corev1alpha1.Node
	// states is what the checks found, indexed by the first rule that asks for it.
	states map[string]*telemetryv1alpha1.ConsistencyState
}

func (v *view) find(rule *corev1alpha1.AlarmRule, pipeline *corev1alpha1.Pipeline) verdict {
	if channel := v.channels[pipeline.ChannelId]; channel == nil || !strings.EqualFold(channel.Status, "START") {
		return verdict{known: true, text: "管道未运行"}
	}
	if rule.MonitorName != NodeOffline && v.heldByKeyCommand(pipeline.Id) {
		// A command that corrects rows by their keys holds the incremental source of a started pipeline for as
		// long as it runs, so the delay, the position and the commits say nothing of how the pipeline is: no
		// alarm is raised for them and none is recovered. A node that is offline is another matter.
		return verdict{}
	}
	switch rule.MonitorName {
	case DelayTime:
		return v.delay(rule, pipeline)
	case PipelineTimeout:
		return v.pipelineTimeout(rule, pipeline)
	case PositionTimeout:
		return v.positionTimeout(rule, pipeline)
	case ProcessTimeout:
		return v.processTimeout(rule, pipeline)
	case NodeOffline:
		return v.nodeOffline(rule, pipeline)
	case Consistency:
		return v.consistency(rule, pipeline)
	}
	return verdict{}
}

// heldByKeyCommand reports whether a command that corrects rows by their keys is active on the pipeline. On a
// started channel such a command takes the incremental source over while it runs; a full sync needs the channel to
// be paused or stopped, so it never holds the source of a pipeline that is judged here.
func (v *view) heldByKeyCommand(pipelineID string) bool {
	for _, command := range v.snapshot.Commands {
		if command.PipelineId == pipelineID && (command.Status == "PENDING" || command.Status == "RUNNING") && runtimev1alpha1.KeyAction(command.Action) {
			return true
		}
	}
	return false
}

// recent reports whether a report made at the time is new enough to say how the pipeline is. A time
// that is ahead of this one, a node whose clock is fast, is as new as it can be.
func (v *view) recent(at time.Time, window time.Duration) bool {
	return !at.IsZero() && v.now.Sub(at) <= window
}

func (v *view) delay(rule *corev1alpha1.AlarmRule, pipeline *corev1alpha1.Pipeline) verdict {
	worst := int64(-1)
	for _, metric := range v.snapshot.Metrics {
		if metric.PipelineId == pipeline.Id && v.recent(metav1.Time(metric.At), SampleWindow) {
			worst = max(worst, metric.DelayMs)
		}
	}
	if worst < 0 {
		return verdict{}
	}
	seconds := float64(worst) / 1000
	text := fmt.Sprintf("同步延迟 %s 秒，阈值 %s 秒", number(seconds), number(rule.Threshold))
	return verdict{known: true, active: seconds >= rule.Threshold, value: seconds, text: text}
}

// pipelineTimeout is the time since the load stage last committed a batch. It reports the position
// of each batch that it commits, so a pipeline that is stuck is one that reports nothing more.
func (v *view) pipelineTimeout(rule *corev1alpha1.AlarmRule, pipeline *corev1alpha1.Pipeline) verdict {
	var latest time.Time
	for _, status := range v.snapshot.Statuses {
		if status.PipelineId == pipeline.Id && status.Stage == "LOAD" {
			if at := metav1.Time(status.At); at.After(latest) {
				latest = at
			}
		}
	}
	if latest.IsZero() {
		return verdict{}
	}
	seconds := max(0, v.now.Sub(latest).Seconds())
	text := fmt.Sprintf("装载端已 %s 秒没有提交批次，阈值 %s 秒", number(seconds), number(rule.Threshold))
	return verdict{known: true, active: seconds >= rule.Threshold, value: seconds, text: text}
}

// positionTimeout is the time since the position that the select stage reports last moved. The
// stage reports in rounds, so a report that is old says nothing of the position: the node is away,
// which its own rule is for.
func (v *view) positionTimeout(rule *corev1alpha1.AlarmRule, pipeline *corev1alpha1.Pipeline) verdict {
	var moved time.Time
	for _, status := range v.snapshot.Statuses {
		if status.PipelineId != pipeline.Id || status.Stage != "SELECT" || !v.recent(metav1.Time(status.At), statusWindow) {
			continue
		}
		if at := metav1.Time(status.PositionAt); at.After(moved) {
			moved = at
		}
	}
	if moved.IsZero() {
		return verdict{}
	}
	seconds := max(0, v.now.Sub(moved).Seconds())
	text := fmt.Sprintf("读取位点已 %s 秒没有前进，阈值 %s 秒", number(seconds), number(rule.Threshold))
	return verdict{known: true, active: seconds >= rule.Threshold, value: seconds, text: text}
}

// processTimeout is the longest that a stage of a batch took, among the batches reported lately.
func (v *view) processTimeout(rule *corev1alpha1.AlarmRule, pipeline *corev1alpha1.Pipeline) verdict {
	worst, stage := int64(-1), ""
	for _, metric := range v.snapshot.Metrics {
		if metric.PipelineId != pipeline.Id || !v.recent(metav1.Time(metric.At), SampleWindow) {
			continue
		}
		for name, took := range map[string]int64{"select": metric.SelectMs, "extract": metric.ExtractMs, "transform": metric.TransformMs, "load": metric.LoadMs} {
			if took > worst || took == worst && name < stage {
				worst, stage = took, name
			}
		}
	}
	if worst < 0 {
		return verdict{}
	}
	seconds := float64(worst) / 1000
	text := fmt.Sprintf("批次的 %s 阶段耗时 %s 秒，阈值 %s 秒", stage, number(seconds), number(rule.Threshold))
	return verdict{known: true, active: seconds >= rule.Threshold, value: seconds, text: text}
}

// nodeOffline is the longest that a node of the pipeline has been away. A node that has not
// been seen at all is not counted: it may be one that nobody has started yet. A node that is turned
// off is the operator's doing.
func (v *view) nodeOffline(rule *corev1alpha1.AlarmRule, pipeline *corev1alpha1.Pipeline) verdict {
	var gone []string
	longest := 0.0
	seen := map[string]bool{}
	for _, list := range [][]string{pipeline.SelectNodes, pipeline.ExtractNodes, pipeline.LoadNodes} {
		for _, id := range list {
			node := v.nodes[id]
			if seen[id] || node == nil || !node.Enabled || node.LastSeen == nil || strings.EqualFold(node.Status, "ONLINE") {
				continue
			}
			seen[id] = true
			away := max(0, v.now.Sub(metav1.Time(node.LastSeen)).Seconds())
			if away >= rule.Threshold {
				gone = append(gone, node.Name)
				longest = max(longest, away)
			}
		}
	}
	if len(gone) == 0 {
		return verdict{known: true, text: "节点均在线"}
	}
	return verdict{known: true, active: true, value: longest, text: fmt.Sprintf("节点 %s 已离线 %s 秒，阈值 %s 秒", strings.Join(gone, "、"), number(longest), number(rule.Threshold))}
}

// consistency is the longest that a check of the pipeline has been finding a difference or failing, in cycles in a
// row, among the checks that are enabled. A check that is turned off is the operator's doing, as a channel that is
// stopped is, and what it found is not counted; one that has not run has found nothing. What the checks found is
// always known, so a rule that was firing recovers when the checks that were behind it are gone.
func (v *view) consistency(rule *corev1alpha1.AlarmRule, pipeline *corev1alpha1.Pipeline) verdict {
	if v.states == nil {
		v.states = make(map[string]*telemetryv1alpha1.ConsistencyState, len(v.snapshot.ConsistencyStates))
		for _, state := range v.snapshot.ConsistencyStates {
			v.states[state.Id] = state
		}
	}
	enabled, reached := 0, 0
	var worst *corev1alpha1.ConsistencyCheck
	var worstState *telemetryv1alpha1.ConsistencyState
	for _, check := range v.snapshot.ConsistencyChecks {
		if check.PipelineId != pipeline.Id || !check.Enabled {
			continue
		}
		enabled++
		state := v.states[check.Id]
		if state == nil {
			continue
		}
		if state.BadStreak > 0 && float64(state.BadStreak) >= rule.Threshold {
			reached++
		}
		if worstState == nil || cmp.Or(cmp.Compare(worstState.BadStreak, state.BadStreak), strings.Compare(check.Name, worst.Name), strings.Compare(check.Id, worst.Id)) < 0 {
			worst, worstState = check, state
		}
	}
	threshold := number(rule.Threshold)
	switch {
	case enabled == 0:
		return verdict{known: true, text: "没有启用的校验"}
	case worstState == nil || worstState.BadStreak == 0:
		return verdict{known: true, text: fmt.Sprintf("校验没有连续的差异或失败，阈值 %s 个周期", threshold)}
	case reached == 0:
		return verdict{known: true, value: float64(worstState.BadStreak), text: fmt.Sprintf("校验 %s 连续 %d 个周期发现差异或失败，阈值 %s 个周期", worst.Name, worstState.BadStreak, threshold)}
	}
	text := fmt.Sprintf("校验 %s 连续 %d 个周期%s，阈值 %s 个周期", worst.Name, worstState.BadStreak, consistencyFinding(worstState), threshold)
	if reached > 1 {
		text += fmt.Sprintf("，另有 %d 条校验同样达到阈值", reached-1)
	}
	return verdict{known: true, active: true, value: float64(worstState.BadStreak), text: text}
}

// maxListedTables bounds the number of differing tables named in a notice.
const maxListedTables = 3

// consistencyFinding summarizes the tables and cycles responsible for a consistency alarm.
func consistencyFinding(state *telemetryv1alpha1.ConsistencyState) string {
	switch state.Status {
	case consistency.Failed:
		if state.Message == "" {
			return "失败"
		}
		return "失败：" + state.Message
	case consistency.Different:
		var tables []string
		for _, problem := range state.Problems {
			if problem.Status == consistency.Different {
				tables = append(tables, problem.Schema+"."+problem.Table)
			}
		}
		switch {
		case len(tables) == 0:
			return "发现差异"
		case len(tables) > maxListedTables:
			return fmt.Sprintf("发现差异：%s 等 %d 张表", strings.Join(tables[:maxListedTables], "、"), len(tables))
		}
		return "发现差异：" + strings.Join(tables, "、")
	}
	return "发现差异或失败"
}

// number writes a count of seconds to the millisecond, which is as exactly as a threshold can be set, and
// without the zeros that follow what is left: 60 and 35.1 and 0.001.
func number(value float64) string {
	return strings.TrimSuffix(strings.TrimRight(strconv.FormatFloat(value, 'f', 3, 64), "0"), ".")
}

// latest returns, for each rule that has events, the place in events of the last of them: the newest, and
// of two that are of the same time the one that comes later.
func latest(events []*telemetryv1alpha1.AlarmEvent) map[string]int {
	result := make(map[string]int)
	for i, event := range events {
		if event == nil || event.RuleId == "" {
			continue
		}
		if j, found := result[event.RuleId]; !found || !metav1.Time(event.At).Before(metav1.Time(events[j].At)) {
			result[event.RuleId] = i
		}
	}
	return result
}

func lastEvents(events []*telemetryv1alpha1.AlarmEvent) map[string]last {
	result := make(map[string]last)
	for id, i := range latest(events) {
		result[id] = last{firing: !events[i].Recovered, at: metav1.Time(events[i].At)}
	}
	return result
}

// Retain drops the oldest of the events until there are no more than limit, except that the last event of
// each of the rules that there are is never dropped, whatever its age. What a rule has said last is what
// the next thing that it says is decided from, so a rule that is quiet for long, as one is that has
// nothing new to say while its condition holds, would otherwise say it again, or never say that it is over.
// What remains is limit events, or the last event of each rule where there are more rules than that.
func Retain(events []*telemetryv1alpha1.AlarmEvent, rules []*corev1alpha1.AlarmRule, limit int) []*telemetryv1alpha1.AlarmEvent {
	over := len(events) - limit
	if over <= 0 {
		return events
	}
	exists := make(map[string]bool, len(rules))
	for _, rule := range rules {
		exists[rule.Id] = true
	}
	pinned := make(map[int]bool, len(rules))
	for id, i := range latest(events) {
		if exists[id] {
			pinned[i] = true
		}
	}
	kept := make([]*telemetryv1alpha1.AlarmEvent, 0, len(events))
	for i, event := range events {
		if over > 0 && !pinned[i] {
			over--
			continue
		}
		kept = append(kept, event)
	}
	return kept
}

func interval(rule *corev1alpha1.AlarmRule) time.Duration {
	if rule.IntervalSeconds > 0 {
		return time.Duration(rule.IntervalSeconds) * time.Second
	}
	return DefaultInterval
}

// repeat reports whether a rule that said something at then says it again at now. A clock that was
// set back never keeps a rule quiet for longer than its interval.
func repeat(rule *corev1alpha1.AlarmRule, then, now time.Time) bool {
	elapsed := now.Sub(then)
	return elapsed < 0 || elapsed >= interval(rule)
}

// newView indexes a snapshot for the evaluation of its rules at now.
func newView(snapshot *runtimev1alpha1.Snapshot, now time.Time) *view {
	v := &view{snapshot: snapshot, now: now, pipelines: map[string]*corev1alpha1.Pipeline{}, channels: map[string]*corev1alpha1.Channel{}, nodes: map[string]*corev1alpha1.Node{}}
	for _, pipeline := range snapshot.Pipelines {
		v.pipelines[pipeline.Id] = pipeline
	}
	for _, channel := range snapshot.Channels {
		v.channels[channel.Id] = channel
	}
	for _, node := range snapshot.Nodes {
		v.nodes[node.Id] = node
	}
	return v
}
