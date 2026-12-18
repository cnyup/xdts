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
	weight := func(row *datav1alpha1.RowEvent) int64 {
		pair, _ := e.findPair(row.PairId)
		if pull {
			return pair.GetPair().GetPullWeight()
		}
		return pair.GetPair().GetPushWeight()
	}
	for begin := 0; begin < len(ordered); {
		end := begin + 1
		for end < len(ordered) && ordered[end].TransactionId == ordered[begin].TransactionId {
			end++
		}
		transaction := ordered[begin:end]
		if len(transaction) > 1 {
			less := func(i, j int) bool { return weight(transaction[i]) < weight(transaction[j]) }
			if !sort.SliceIsSorted(transaction, less) {
				sort.SliceStable(transaction, less)
			}
		}
		begin = end
	}
	return ordered
}
