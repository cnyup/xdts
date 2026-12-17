package validation

import (
	"errors"
	"strings"
	"unicode"
)

type usernameSet map[string]struct{}

// add validates one account name and enforces case-insensitive uniqueness.
func (names usernameSet) add(name string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return errors.New("username must not be blank")
	}
	if trimmed != name {
		return errors.New("username must not begin or end with whitespace")
	}
	// Map each Unicode simple-fold class to its smallest rune, matching strings.EqualFold.
	key := strings.Map(func(r rune) rune {
		for {
			next := unicode.SimpleFold(r)
			if next <= r {
				return next
			}
			r = next
		}
	}, name)
	if _, exists := names[key]; exists {
		return errors.New("username is already in use (case-insensitive)")
	}
	names[key] = struct{}{}
	return nil
}
