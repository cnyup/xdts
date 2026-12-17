// Package config completes independently owned command bootstrap settings.
package config

import (
	"errors"

	bootstrapconfig "xdts.io/mysql/internal/config"
)

// Config contains the bootstrap settings prepared and validated by options.
type Config struct {
	ComponentConfig *bootstrapconfig.Config
}

type completedConfig struct {
	componentConfig *bootstrapconfig.Config
}

// CompletedConfig holds a configuration snapshot prepared by Complete.
// Its zero value cannot be used to run a service.
type CompletedConfig struct {
	*completedConfig
}

// Complete copies the current bootstrap settings into a completed value that shares nothing with them.
func (c *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{componentConfig: c.ComponentConfig.Clone()}}
}

// BootstrapConfig returns an independent copy of the completed settings.
func (c CompletedConfig) BootstrapConfig() (*bootstrapconfig.Config, error) {
	if c.completedConfig == nil {
		return nil, errors.New("bootstrap configuration is not completed")
	}
	return c.componentConfig.Clone(), nil
}
