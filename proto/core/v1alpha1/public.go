package v1alpha1

import (
	"strings"

	"google.golang.org/protobuf/proto"
)

// Public returns an independent copy of the node for API responses.
func (x *Node) Public() *Node {
	return x.DeepCopy()
}

// Public returns an independently owned endpoint without connection credentials.
func (x *DataSource) Public() *DataSource {
	if x == nil {
		return nil
	}
	out := proto.Clone(x).(*DataSource)
	out.Password = ""
	for key := range out.Properties {
		lower := strings.ToLower(key)
		if strings.Contains(lower, "password") || strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "credential") || lower == "dsn" || lower == "authorization" || lower == "connection_string" || lower == "private_key" || lower == "api_key" {
			delete(out.Properties, key)
		}
	}
	return out
}

// Public returns an independently owned user without password material.
func (x *User) Public() *User {
	if x == nil {
		return nil
	}
	out := proto.Clone(x).(*User)
	out.Password = ""
	return out
}
