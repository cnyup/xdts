package engine

import (
	"sort"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

// orderRowsByWeight applies ascending pair weights within each contiguous source
// transaction. It neither mutates the caller's slice nor crosses transaction
// boundaries. Equal weights preserve event order, including repeated keys.
func (e *Engine) orderRowsByWeight(events []*datav1alpha1.RowEvent, pull bool) []*datav1alpha1.RowEvent {
	ordered := append([]*datav1alpha1.RowEvent(nil), events...)
	weights := make(map[string]int64, len(e.config.Pairs))
	for _, pair := range e.config.Pairs {
		weight := pair.Pair.PushWeight
		if pull {
			weight = pair.Pair.PullWeight
		}
		weights[pair.Pair.Id] = weight
	}
	for begin := 0; begin < len(ordered); {
		end := begin + 1
		for end < len(ordered) && ordered[end].TransactionId == ordered[begin].TransactionId {
			end++
		}
		transaction := ordered[begin:end]
		sort.SliceStable(transaction, func(i, j int) bool {
			return weights[transaction[i].PairId] < weights[transaction[j].PairId]
		})
		begin = end
	}
	return ordered
}
