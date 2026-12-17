package app

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"

	"github.com/xmapst/xslog"

	bootstrapconfig "xdts.io/mysql/internal/config"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// logOutput owns the file lifetime; building a second handler for node log
// forwarding reuses the same file and never replaces xslog package state.
type logOutput struct {
	level     slog.LevelVar
	initLevel sync.Once
	config    *corev1alpha1.LogConfiguration
	writer    io.Writer
	file      io.Closer
	once      sync.Once
	err       error
}

// startupLogCapture applies the configured rendering and threshold while the
// file is being opened. xslog.OpenFile itself emits package-level slog records.
// Attach flushes those records and routes retained handlers to the final writer.
type startupLogCapture struct {
	config *corev1alpha1.LogConfiguration
	lock   sync.Mutex
	buffer bytes.Buffer
	writer io.Writer
}

// Handler renders startup records through this capture.
func (c *startupLogCapture) Handler(attrs ...slog.Attr) slog.Handler {
	return (&logOutput{config: c.config, writer: c}).Handler(nil, attrs...)
}

// Write buffers startup records until the final output is attached.
func (c *startupLogCapture) Write(body []byte) (int, error) {
	c.lock.Lock()
	defer c.lock.Unlock()
	if c.writer != nil {
		return c.writer.Write(body)
	}
	return c.buffer.Write(body)
}

// Attach flushes buffered records and binds the final output once.
func (c *startupLogCapture) Attach(output *logOutput) error {
	c.lock.Lock()
	defer c.lock.Unlock()
	if c.writer != nil || output == nil || output.writer == nil {
		return errors.New("attach startup log output failed")
	}
	if c.buffer.Len() != 0 {
		n, err := output.writer.Write(c.buffer.Bytes())
		if err != nil || n != c.buffer.Len() {
			return errors.New("flush startup logs failed")
		}
	}
	c.buffer.Reset()
	c.writer = output.writer
	return nil
}

// Handler forwards one-line JSON to the configured destination and extra writer
// with the same configured level threshold.
func (o *logOutput) Handler(extra io.Writer, attrs ...slog.Attr) slog.Handler {
	o.initLevel.Do(func() { o.setLevel(o.config.GetLevel()) })
	options := []xslog.Option{
		xslog.WithWriter(o.writer),
		xslog.WithLevel(&o.level),
		xslog.WithTemplate(bootstrapconfig.LogTpl),
	}
	if extra != nil {
		options = append(options, xslog.WithWriter(io.MultiWriter(o.writer, extra)))
	}
	var handler = xslog.NewHandler(options...)
	if len(attrs) != 0 {
		return handler.WithAttrs(attrs)
	}
	return handler
}

func (o *logOutput) setLevel(text string) {
	var level slog.Level
	if level.UnmarshalText([]byte(text)) == nil {
		o.level.Set(level)
	}
}

// toFile reports whether the output is a log file, and not the console.
func (o *logOutput) toFile() bool { return o.file != nil }

// Close releases the owned log file once.
func (o *logOutput) Close() error {
	o.once.Do(func() {
		if o.file != nil {
			o.err = o.file.Close()
		}
	})
	return o.err
}

func newStartupLogCapture(cfg *corev1alpha1.LogConfiguration) (*startupLogCapture, error) {
	if err := bootstrapconfig.ValidateLogConfiguration(cfg); err != nil {
		return nil, err
	}
	return &startupLogCapture{config: cfg}, nil
}

func newLogOutput(cfg *corev1alpha1.LogConfiguration) (*logOutput, error) {
	if err := bootstrapconfig.ValidateLogConfiguration(cfg); err != nil {
		return nil, err
	}
	output := &logOutput{config: cfg}
	writers := make([]io.Writer, 0, 2)
	if cfg.GetFile() != "" {
		file, err := xslog.OpenFile(cfg.GetFile(),
			xslog.WithMaxSizeMB(int(cfg.GetMaxSizeMB())), xslog.WithMaxBackups(int(cfg.GetMaxBackups())),
			xslog.WithMaxAgeDays(int(cfg.GetMaxAgeDays())), xslog.WithRotationHours(int(cfg.GetRotationHours())),
			xslog.WithCompression(cfg.GetCompression()))
		if err != nil {
			return nil, fmt.Errorf("open configured log file failed: %w", err)
		}
		output.file = file
		writers = append(writers, file)
	} else {
		writers = append(writers, os.Stdout)
	}
	output.writer = io.MultiWriter(writers...)
	return output, nil
}
