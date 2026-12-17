package node

import (
	"xdts.io/mysql/internal/engine"
	stagetask "xdts.io/mysql/internal/node/stage"
	"xdts.io/mysql/internal/store"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// engineFactory makes the engines that transform and load the batches of a pipeline. What the load
// stage keeps of a batch, its receipts, intents and DDL journals, belongs in the node-local store,
// never in a business schema, and is deleted once the checkpoint of the pipeline has passed the batch.
// The checkpoint is ordered as the node orders it everywhere else, see positionAtLeast.
func engineFactory(persistence store.Interface) func(*runtimev1alpha1.PipelineConfig) (stagetask.Processor, error) {
	retention := engine.NewRetention(persistence, positionAtLeast)
	return func(pc *runtimev1alpha1.PipelineConfig) (stagetask.Processor, error) {
		return engine.New(pc, engine.WithStore(persistence), engine.WithRetention(retention))
	}
}
