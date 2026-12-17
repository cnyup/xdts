package config

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"unicode"

	"github.com/xmapst/xslog"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// LogTpl defines the structured log fields emitted by the CLI and services.
const LogTpl = `{"@time":${Time},"@level":${Level},"@source":${Source},"@file_name":${FileName},"@package":${Package},"@file":${File},"@line":${Line},"@function":${Function},"@pid":${PID},"@message":${Message}}`

func (c *Config) logDefaults() map[string]any {
	return map[string]any{
		"log.level": "info",
		"log.file":  "", "log.maxSizeMB": xslog.DefaultMaxSizeMB,
		"log.maxBackups": xslog.DefaultMaxBackups, "log.maxAgeDays": xslog.DefaultMaxAgeDays,
		"log.rotationHours": xslog.DefaultRotationHours, "log.compression": xslog.CompressionNone,
	}
}

func (c *Config) validateLogFields(fields map[string]any) error {
	for _, field := range []string{"level", "file", "compression"} {
		if _, ok := fields["log."+field].(string); !ok {
			return fmt.Errorf("%s must be a string", "spec.log."+field)
		}
	}
	for _, field := range []string{"maxSizeMB", "maxBackups", "maxAgeDays", "rotationHours"} {
		value := reflect.ValueOf(fields["log."+field])
		valid := value.IsValid()
		if valid {
			switch value.Kind() {
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
				valid = value.Int() >= math.MinInt && value.Int() <= math.MaxInt
			case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
				valid = value.Uint() <= math.MaxInt
			case reflect.Float64:
				f := value.Float()
				valid = !math.IsInf(f, 0) && !math.IsNaN(f) && math.Trunc(f) == f && f >= math.MinInt && f < math.MaxInt
			default:
				valid = false
			}
		}
		if !valid {
			return fmt.Errorf("%s must be an integer", "spec.log."+field)
		}
	}
	return nil
}

// ValidateLogConfiguration checks log destinations, rendering choices and rotation bounds.
func ValidateLogConfiguration(c *corev1alpha1.LogConfiguration) error {
	if c == nil {
		return errors.New("spec.log is required")
	}
	switch c.GetLevel() {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("spec.log.level must be debug, info, warn or error")
	}
	if c.GetFile() != strings.TrimSpace(c.GetFile()) || strings.ContainsFunc(c.GetFile(), unicode.IsControl) {
		return errors.New("spec.log.file must be an empty value or a valid path without surrounding whitespace")
	}
	if c.GetMaxSizeMB() < 1 || c.GetMaxSizeMB() > 1<<20 {
		return errors.New("spec.log.maxSizeMB must be between 1 and 1048576")
	}
	if c.GetMaxBackups() < 0 || c.GetMaxBackups() > 10000 {
		return errors.New("spec.log.maxBackups must be between 0 and 10000")
	}
	if c.GetMaxAgeDays() < 0 || c.GetMaxAgeDays() > 36500 {
		return errors.New("spec.log.maxAgeDays must be between 0 and 36500")
	}
	if c.GetRotationHours() < 0 || c.GetRotationHours() > 87600 {
		return errors.New("spec.log.rotationHours must be between 0 and 87600")
	}
	switch c.GetCompression() {
	case xslog.CompressionNone, xslog.CompressionGzip, xslog.CompressionZstd:
	default:
		return errors.New("spec.log.compression must be none, gzip or zstd")
	}
	return nil
}
