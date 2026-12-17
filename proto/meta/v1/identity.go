package v1

import "uuid"

// NewID returns a canonical UUIDv7 message or resource identity.
func NewID() string { return uuid.NewV7().String() }

// ValidID accepts 1 to 80 ASCII letters, digits, underscores, or hyphens.
func ValidID(v string) bool {
	if len(v) == 0 || len(v) > 80 {
		return false
	}
	for i := range len(v) {
		c := v[i]
		if !isIdentifierLetter(c) && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// ValidIdentifier accepts a SQL identifier of up to 128 ASCII bytes, beginning
// with a letter or underscore and continuing with letters, digits, '_' or '$'.
func ValidIdentifier(v string) bool {
	if len(v) == 0 || len(v) > 128 || !isIdentifierLetter(v[0]) && v[0] != '_' {
		return false
	}
	for i := 1; i < len(v); i++ {
		c := v[i]
		if !isIdentifierLetter(c) && (c < '0' || c > '9') && c != '_' && c != '$' {
			return false
		}
	}
	return true
}

func isIdentifierLetter(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}
