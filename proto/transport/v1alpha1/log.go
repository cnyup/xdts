package v1alpha1

import "log/slog"

// LogValue names the node of an enrollment and leaves the token and the request out of logs.
func (x *EnrollRequest) LogValue() slog.Value {
	return slog.GroupValue(slog.String("node_id", x.GetNodeId()))
}

// LogValue says when a grant ends and leaves its certificate and the key of the node out of logs.
func (x *CredentialGrant) LogValue() slog.Value {
	return slog.GroupValue(slog.Int64("not_after", x.GetNotAfter()))
}
