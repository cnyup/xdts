package v1alpha1

// MaxBatchSize bounds JSON expansion during row validation. The complete signed
// P2P envelope is independently limited to 64 MiB before publication.
const MaxBatchSize = 128 << 20
