package iproto

// ManagerRoute returns the topic for a node message sent to the manager.
func ManagerRoute(kind, nodeID string) string { return "manager." + kind + "." + nodeID }

// NodeRoute returns the topic for a message sent to a specific node.
func NodeRoute(nodeID, kind string) string { return "node." + nodeID + "." + kind }

// PipelineDataRoute returns the topic for a pipeline's independent data queue.
// The pipeline and processing state remain in the signed envelope and batch;
// the queue itself is isolated by pipeline ID.
func PipelineDataRoute(pipelineID string) string { return "data." + pipelineID }

// ControlRoute returns the pipeline's durable control-message topic.
func ControlRoute(pipelineID string) string { return "control." + pipelineID }

// ControlCommitFailed tells the source owner that a loader abandoned a window batch.
const ControlCommitFailed = "COMMIT_FAILED"

// ControlReceiptJobDone confirms that the source durably completed a synchronization command.
const ControlReceiptJobDone = "RECEIPT_JOB_DONE"
