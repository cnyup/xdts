package validation

// ValidCheckpointName reports whether a logical checkpoint is one exact topic word.
func ValidCheckpointName(name string) bool {
	if len(name) == 0 || len(name) > 180 {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}
