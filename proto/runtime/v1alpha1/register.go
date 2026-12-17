// Package v1alpha1 identifies the schemas of signed runtime messages carried
// by Protobuf envelopes between the manager and nodes.
package v1alpha1

import metav1 "xdts.io/mysql/proto/meta/v1"

const (
	// GroupName identifies the runtime message API group.
	GroupName = "runtime.mysql.xdts.io"
	// Version identifies this runtime message schema version.
	Version = "v1alpha1"
	// APIVersion is the serialized apiVersion of runtime message envelopes.
	APIVersion = GroupName + "/" + Version
)

// GroupVersion returns the group and version of runtime message envelopes.
func GroupVersion() metav1.GroupVersion {
	return metav1.GroupVersion{Group: GroupName, Version: Version}
}
