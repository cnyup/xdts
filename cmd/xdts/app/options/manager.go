package options

import (
	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	bootstrapconfig "xdts.io/mysql/internal/config"
)

// ManagerOptions owns command flags and the manager configuration loader.
type ManagerOptions struct {
	bootstrapOptions
}

// Config loads and validates settings for the manager role.
func (o *ManagerOptions) Config() (*appconfig.Config, error) {
	cfg, err := o.load()
	if err != nil {
		return nil, err
	}
	if err := cfg.ValidateManager(); err != nil {
		return nil, err
	}
	return &appconfig.Config{ComponentConfig: cfg}, nil
}

// NewManagerOptions prepares independent manager options with a replaceable loader.
// A nil loader selects the process bootstrap configuration loader.
func NewManagerOptions(loadConfig func(string) (*bootstrapconfig.Config, error)) *ManagerOptions {
	return &ManagerOptions{bootstrapOptions: newBootstrapOptions(loadConfig)}
}
