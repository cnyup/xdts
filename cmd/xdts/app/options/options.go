// Package options binds command flags and validates role bootstrap settings.
package options

import (
	"github.com/spf13/pflag"

	bootstrapconfig "xdts.io/mysql/internal/config"
)

type bootstrapOptions struct {
	ConfigFile string
	LogLevel   string
	loader     func(string) (*bootstrapconfig.Config, error)
}

// AddFlags binds the configuration path to this options instance.
func (o *bootstrapOptions) AddFlags(flags *pflag.FlagSet) {
	flags.StringVar(&o.LogLevel, "log-level", "", "log threshold (debug, info, warn, error)")
	flags.StringVar(&o.ConfigFile, "config", o.ConfigFile, "bootstrap JSON, YAML or TOML configuration file")
}

func (o *bootstrapOptions) load() (*bootstrapconfig.Config, error) {
	loader := o.loader
	if loader == nil {
		loader = bootstrapconfig.Load
	}
	cfg, err := loader(o.ConfigFile)
	if err != nil {
		return nil, err
	}
	if o.LogLevel != "" {
		cfg.LevelFlag = o.LogLevel
		cfg.Log.Level = &o.LogLevel
		if err = bootstrapconfig.ValidateLogConfiguration(cfg.Log); err != nil {
			return nil, err
		}
	}
	return cfg, nil
}

func newBootstrapOptions(loader func(string) (*bootstrapconfig.Config, error)) bootstrapOptions {
	if loader == nil {
		loader = bootstrapconfig.Load
	}
	return bootstrapOptions{loader: loader}
}
