// SPDX-License-Identifier: GPL-3.0-or-later

package quadveil

import "fmt"

type options struct {
	mode          string
	customPattern string
	paddingMin    int
	paddingMax    int
}

func (o *options) apply(opts ...Option) error {
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	if o.paddingMin < 0 || o.paddingMax > 100 || o.paddingMin > o.paddingMax {
		return fmt.Errorf("padding must satisfy 0 <= min <= max <= 100, got %d..%d", o.paddingMin, o.paddingMax)
	}
	return nil
}

// Option configures a Cipher constructed by New. Options are applied in order;
// the last option for a setting wins. Options returned by this package can be
// reused across calls to New, including concurrent calls.
type Option func(*options)

// WithMode selects "entropy", "prefer_entropy", "ascii", or "prefer_ascii".
// An empty mode selects entropy. New validates the final mode.
func WithMode(mode string) Option {
	return func(o *options) { o.mode = mode }
}

// WithCustomPattern selects an entropy layout with exactly two x, two p and
// four v symbols. ASCII mode takes precedence over this pattern.
func WithCustomPattern(pattern string) Option {
	return func(o *options) { o.customPattern = pattern }
}

// WithPadding sets the minimum and maximum per-slot padding probabilities in
// percent. New requires 0 <= min <= max <= 100. Defaults are zero and zero.
func WithPadding(min, max int) Option {
	return func(o *options) {
		o.paddingMin = min
		o.paddingMax = max
	}
}
