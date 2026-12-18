package v1alpha1

import (
	"errors"
	"fmt"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// ResolvePairScript copies the program explicitly bound to a mapping.
func (x *Snapshot) ResolvePairScript(pair *corev1alpha1.DataMediaPair) (*corev1alpha1.Script, error) {
	if x == nil || pair == nil {
		return nil, errors.New("snapshot and mapping are required")
	}
	if pair.ScriptId == "" {
		return nil, nil
	}
	for _, script := range x.Scripts {
		if script != nil && script.Id == pair.ScriptId {
			return script.DeepCopy(), nil
		}
	}
	return nil, errors.New("mapping script does not exist or remains referenced")
}

// ValidateScripts checks active and archived Lua execution configurations.
func (x *RuntimeConfig) ValidateScripts() error {
	for i, pipeline := range x.GetPipelines() {
		if err := pipeline.ValidateScripts(); err != nil {
			return fmt.Errorf("invalid pipeline %d script: %w", i, err)
		}
	}
	for i, historical := range x.GetHistory() {
		if err := historical.GetConfig().ValidateScripts(); err != nil {
			return fmt.Errorf("invalid history %d script: %w", i, err)
		}
	}
	return nil
}

// HasLuaMappings reports whether the pipeline runs Lua during extraction.
func (x *PipelineConfig) HasLuaMappings() bool {
	for _, pair := range x.GetPairs() {
		if pair.GetScript() != nil {
			return true
		}
	}
	return false
}

// ValidateScripts verifies script binding, size and execution bounds.
func (x *PipelineConfig) ValidateScripts() error {
	for _, pair := range x.GetPairs() {
		scriptID := pair.GetPair().GetScriptId()
		program := pair.GetScript()
		if program == nil {
			if scriptID != "" {
				return errors.New("mapping script is missing from execution configuration")
			}
			continue
		}
		if scriptID == "" || program.Id != scriptID {
			return errors.New("mapping script does not match execution configuration")
		}
		if len(program.Script) == 0 || len(program.Script) > 64<<10 || program.TimeoutMs < 0 || program.TimeoutMs > 5000 {
			return errors.New("lua script or timeout exceeds supported bounds")
		}
	}
	return nil
}
