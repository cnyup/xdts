package node

import "strings"

func (n *runtimeOwner) outboxCount(class string) int {
	count := 0
	for _, job := range n.state.Outbox {
		if outboxClass(job.Route) == class {
			count++
		}
	}
	return count
}

func outboxLimit(class string) int {
	switch class {
	case "log":
		return 1024
	case "report":
		return 2048
	default:
		return 4096
	}
}

// outboxClass keeps diagnostic logs and Manager reports from using the slots
// reserved for pipeline data, claims and acknowledgements.
func outboxClass(route string) string {
	if strings.HasPrefix(route, "manager.log.") {
		return "log"
	}
	if strings.HasPrefix(route, "manager.") {
		return "report"
	}
	return "business"
}
