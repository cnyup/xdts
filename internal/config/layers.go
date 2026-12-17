package config

import (
	"errors"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"unicode"

	"github.com/knadh/koanf/providers/confmap"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
)

// WatchLevel only applies a valid local log threshold. Tasks remain under
// manager revision control and file changes cannot alter active topology.
func (c *Config) WatchLevel(apply func(string)) (func(), error) {
	if c.FilePath == "" || c.LevelFlag != "" {
		return func() {}, nil
	}
	provider := file.Provider(c.FilePath)
	err := provider.Watch(func(_ any, err error) {
		if err != nil {
			slog.Warn("configuration watcher stopped")
			return
		}
		next, err := Load(c.FilePath)
		if err != nil || next.KindMeta.GetKind() != c.KindMeta.GetKind() {
			slog.Warn("invalid configuration reload ignored")
			return
		}
		apply(next.Log.GetLevel())
		slog.Info("log threshold updated", slog.String("log_level", next.Log.GetLevel()))
	})
	if err != nil {
		return nil, err
	}
	return func() { _ = provider.Unwatch() }, nil
}

// envName converts a dotted config key to a DTS_ variable, preserving acronyms.
func envName(key string) string {
	var b strings.Builder
	b.WriteString("DTS_")
	var prev rune
	for _, r := range key {
		if r == '.' {
			b.WriteRune('_')
		} else {
			if unicode.IsUpper(r) && unicode.IsLower(prev) {
				b.WriteRune('_')
			}
			b.WriteRune(unicode.ToUpper(r))
		}
		prev = r
	}
	return b.String()
}

func applyEnvironment(k *koanf.Koanf, allowed map[string]bool) error {
	values := map[string]any{}
	for key := range allowed {
		value, ok := os.LookupEnv(envName(key))
		if !ok {
			continue
		}
		switch key {
		case "p2p.retryLimit", "log.maxSizeMB", "log.maxBackups", "log.maxAgeDays", "log.rotationHours":
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return errors.New(envName(key) + " must be an integer")
			}
			values[key] = n
		default:
			values[key] = value
		}
	}
	return k.Load(confmap.Provider(values, "."), nil)
}
