package v1alpha1

import (
	"errors"
	"slices"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// ValidateNodes checks explicit stage assignments without changing them.
func (x *Pipeline) ValidateNodes() error {
	if x == nil {
		return errors.New("pipeline is required")
	}
	if len(x.SelectNodes) != 1 || len(x.LoadNodes) != 1 {
		return errors.New("pipeline requires exactly one select node and one load node")
	}
	if !metav1.ValidID(x.SelectNodes[0]) || !metav1.ValidID(x.LoadNodes[0]) {
		return errors.New("pipeline node identity is invalid")
	}
	if !slices.Equal(x.ExtractNodes, x.SelectNodes) {
		return errors.New("pipeline extraction must run on its select node")
	}
	return nil
}
