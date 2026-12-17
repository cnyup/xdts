// Package v1alpha1 defines the versioned telemetry Protobuf API schemas.
package v1alpha1

import metav1 "xdts.io/mysql/proto/meta/v1"

const (
	// GroupName identifies the telemetry API group.
	GroupName = "telemetry.mysql.xdts.io"
	// Version identifies the schema version in this package.
	Version = "v1alpha1"
	// APIVersion is the serialized group and version.
	APIVersion = GroupName + "/" + Version
)

// GroupVersion returns the registered API group and schema version.
func GroupVersion() metav1.GroupVersion {
	return metav1.GroupVersion{Group: GroupName, Version: Version}
}
