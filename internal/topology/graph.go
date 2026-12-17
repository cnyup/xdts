// Package topology analyses replication edges independently of network paths.
package topology

import (
	"errors"
	"fmt"
	core "xdts.io/mysql/proto/core/v1alpha1"
)

// Analyze returns the pipelines whose endpoints belong to the same strongly
// connected component. DML can circulate only with transaction provenance.
// DDL propagation must form a DAG even across channel boundaries.
func Analyze(pipelines []*core.Pipeline) (map[string]bool, error) {
	graph, ddl := map[string][]string{}, map[string][]string{}
	for _, p := range pipelines {
		if p.GetSourceId() == "" || p.TargetId == "" || p.Parameters == nil {
			return nil, errors.New("TOPOLOGY_INVALID_EDGE")
		}
		if p.SourceId == p.TargetId {
			return nil, fmt.Errorf("TOPOLOGY_SELF_LOOP: pipeline %s", p.Id)
		}
		graph[p.SourceId] = append(graph[p.SourceId], p.TargetId)
		if p.Parameters.SyncDdl {
			ddl[p.SourceId] = append(ddl[p.SourceId], p.TargetId)
		}
	}
	components, ddlComponents := componentsOf(graph), componentsOf(ddl)
	protected := make(map[string]bool)
	for _, p := range pipelines {
		if p.Parameters.SyncDdl && ddlComponents[p.SourceId] == ddlComponents[p.TargetId] {
			return nil, fmt.Errorf("TOPOLOGY_DDL_CYCLE: pipeline %s", p.Id)
		}
		if components[p.SourceId] == components[p.TargetId] {
			if p.Parameters.SkipLoadException || p.Parameters.SkipSelectException || p.Parameters.SkipDdlException {
				return nil, fmt.Errorf("TOPOLOGY_UNSAFE_SKIP: pipeline %s", p.Id)
			}
			protected[p.Id] = true
		}
	}
	return protected, nil
}

func componentsOf(graph map[string][]string) map[string]int {
	id, low, component := map[string]int{}, map[string]int{}, map[string]int{}
	stack := []string{}
	var visit func(string)
	visit = func(v string) {
		id[v] = len(id) + 1
		low[v] = id[v]
		stack = append(stack, v)
		for _, w := range graph[v] {
			if id[w] == 0 {
				visit(w)
				low[v] = min(low[v], low[w])
			} else if component[w] == 0 {
				low[v] = min(low[v], id[w])
			}
		}
		if low[v] != id[v] {
			return
		}
		for {
			w := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			component[w] = id[v]
			if w == v {
				break
			}
		}
	}
	for v := range graph {
		if id[v] == 0 {
			visit(v)
		}
	}
	return component
}
