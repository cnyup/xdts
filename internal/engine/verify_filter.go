package engine

// The protocol validates bucket counts as powers of two and bounds every index.
type verifyFilter []bool

func detailBuckets(count uint32, different []uint32) verifyFilter {
	wanted := make(verifyFilter, count)
	for _, bucket := range different {
		if bucket < count {
			wanted[bucket] = true
		}
	}
	return wanted
}

func (f verifyFilter) includes(bucket int) bool {
	return f == nil || len(f) != 0 && f[bucket&(len(f)-1)]
}
