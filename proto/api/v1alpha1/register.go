// Package v1alpha1 defines the first versioned XDTS resource API.
// Business HTTP operations use POST actions, as required by XDTS.
package v1alpha1

import metav1 "xdts.io/mysql/proto/meta/v1"

const (
	// GroupName identifies the XDTS API group.
	GroupName = "api.mysql.xdts.io"
	// Version identifies this resource schema version.
	Version = "v1alpha1"
	// APIVersion is the serialized apiVersion of resources in this package.
	APIVersion = GroupName + "/" + Version
	// APIPath is the versioned HTTP resource prefix.
	APIPath = "/apis/" + APIVersion
)

// GroupVersion returns an independent group/version value.
func GroupVersion() metav1.GroupVersion {
	return metav1.GroupVersion{Group: GroupName, Version: Version}
}
