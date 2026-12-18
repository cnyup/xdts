package node

import (
	"errors"
	"slices"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/transport"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (n *runtimeOwner) validateRuntimeConfiguration(cfg *runtimev1alpha1.RuntimeConfig) error {
	if cfg == nil {
		return errors.New("runtime configuration is required")
	}
	if cfg.NodeId != "" && cfg.NodeId != n.config.GetId() {
		return errors.New("runtime configuration belongs to another node")
	}
	if err := cfg.ValidateAssignments(); err != nil {
		return err
	}
	for _, source := range cfg.Sources {
		if source == nil || source.NodeId != n.config.GetId() {
			return errors.New("runtime data source belongs to another node")
		}
	}
	seen := make(map[string]bool, len(cfg.Pipelines))
	for _, pc := range cfg.Pipelines {
		id := pc.GetPipeline().GetId()
		if !metav1.ValidID(id) || seen[id] {
			return errors.New("runtime pipeline identities must be valid and unique")
		}
		seen[id] = true
		if err := pc.ValidateSourceOwnership(); err != nil {
			return err
		}
		if err := engine.Validate(pc); err != nil {
			return err
		}
		if n.config.GetStorage().GetMysqlDSN() != "" && slices.Contains(pc.Pipeline.LoadNodes, n.config.GetId()) {
			if err := checkSharedLoadReceipts(pc); err != nil {
				return err
			}
		}
	}
	for _, archive := range cfg.History {
		if archive == nil {
			return errors.New("runtime history configuration is required")
		}
		if err := archive.Config.ValidateSourceOwnership(); err != nil {
			return err
		}
		if err := engine.Validate(archive.Config); err != nil {
			return err
		}
	}
	return nil
}

func checkSharedLoadReceipts(pc *runtimev1alpha1.PipelineConfig) error {
	for _, pair := range pc.Pairs {
		if pair.GetTarget().GetProperties()[database.AtomicReceiptSchemaProperty] == "" {
			return errors.New("shared node storage requires atomic load receipts on its target databases")
		}
	}
	return nil
}

// validateSourceCommand checks the receiving node's source ownership. A command
// that is inconsistent in itself, or addressed to another node, never becomes valid.
func (n *runtimeOwner) validateSourceCommand(cmd *runtimev1alpha1.Command) error {
	if cmd.SnapshotResume && cmd.Action != "full-sync" {
		return transport.Permanent(errors.New("snapshot recovery requires a full sync command"))
	}
	if cmd.FullSyncCompletion != "" && (cmd.Action != "full-sync" ||
		cmd.FullSyncCompletion != runtimev1alpha1.FullSyncKeepPaused && cmd.FullSyncCompletion != runtimev1alpha1.FullSyncStartIncremental) {
		return transport.Permanent(errors.New("invalid full sync completion action"))
	}
	switch cmd.Action {
	case "test-source", "list-databases", "list-tables", "list-columns":
	case "sync-keys", "delete-keys", runtimev1alpha1.RepairDeleteKeys:
		if err := cmd.ValidateKeyArguments(); err != nil {
			return transport.Permanent(err)
		}
		return nil
	default:
		return nil
	}
	if cmd.SourceConfig == nil || !metav1.ValidID(cmd.SourceId) || cmd.SourceConfig.Id != cmd.SourceId {
		return transport.Permanent(errors.New("source command configuration is required and must match its identity"))
	}
	if cmd.SourceConfig.NodeId != n.config.GetId() {
		return transport.Permanent(errors.New("source command belongs to another node"))
	}
	for _, source := range n.state.Config.Sources {
		if source.Id == cmd.SourceId && source.NodeId != n.config.GetId() {
			return errors.New("source command belongs to another node")
		}
	}
	return nil
}

func validNodeCommandAction(action string) bool {
	switch action {
	case "read-position", "key-tables", "key-columns", "restart", "reset-position", "delete-position", "full-sync", "cancel-full-sync", "sync-keys", "delete-keys", runtimev1alpha1.RepairDeleteKeys, "verify", "test-source", "list-databases", "list-tables", "list-columns":
		return true
	default:
		return false
	}
}
