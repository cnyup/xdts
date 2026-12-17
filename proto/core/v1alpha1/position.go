package v1alpha1

// Equal reports whether two checkpoints identify the same source position.
// An absent position and an empty position both represent an uninitialized checkpoint.
func (x *Position) Equal(other *Position) bool {
	return x.GetFile() == other.GetFile() && x.GetOffset() == other.GetOffset() && x.GetGtid() == other.GetGtid()
}

// IsZero reports whether the checkpoint is uninitialized.
func (x *Position) IsZero() bool { return x.GetFile() == "" && x.GetOffset() == 0 && x.GetGtid() == "" }
