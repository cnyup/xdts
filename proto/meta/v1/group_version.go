// Package v1 defines the common metadata for XDTS versioned resources.
package v1

// GroupVersion identifies a version within an API group.
type GroupVersion struct {
	Group   string
	Version string
}

// String returns the apiVersion representation of the group and version.
func (v GroupVersion) String() string {
	if v.Group == "" {
		return v.Version
	}
	return v.Group + "/" + v.Version
}

// WithKind returns a resource kind in this group and version.
func (v GroupVersion) WithKind(kind string) *KindMeta {
	return &KindMeta{ApiVersion: v.String(), Kind: kind}
}
