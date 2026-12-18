package v1alpha1_test

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

func TestLegacyStorageOmitsNegotiatedFields(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field string
		zero  proto.Message
		set   proto.Message
	}{
		{"config", "target_ordered", &runtimev1alpha1.PipelineConfig{}, &runtimev1alpha1.PipelineConfig{TargetOrdered: true}},
		{"batch", "window_sequence", &datav1alpha1.DataBatch{}, &datav1alpha1.DataBatch{WindowSequence: 1}},
		{"control", "window_sequence", &runtimev1alpha1.PipelineControl{}, &runtimev1alpha1.PipelineControl{WindowSequence: 1}},
		{"snapshot command", "snapshot_resume", &runtimev1alpha1.Command{}, &runtimev1alpha1.Command{SnapshotResume: true}},
		{"snapshot batch", "snapshot_generation", &datav1alpha1.DataBatch{}, &datav1alpha1.DataBatch{SnapshotGeneration: 1}},
		{"snapshot control", "snapshot_generation", &runtimev1alpha1.PipelineControl{}, &runtimev1alpha1.PipelineControl{SnapshotGeneration: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for index, message := range []proto.Message{tc.zero, tc.set} {
				body, err := valuev1alpha1.MarshalMessageJSON(message)
				if err != nil {
					t.Fatal(err)
				}
				if bytes.Contains(body, []byte(tc.field)) != (index == 1) {
					t.Fatalf("unexpected field presence: %s", body)
				}
				size, ok := valuev1alpha1.MessageJSONSize(message)
				if !ok || size != len(body) {
					t.Fatalf("sizer returned %d, %t for %d encoded bytes", size, ok, len(body))
				}
				decoded := message.ProtoReflect().New().Interface()
				if err := valuev1alpha1.UnmarshalMessageJSON(body, decoded); err != nil || !proto.Equal(message, decoded) {
					t.Fatalf("storage round trip lost ordering state: %v, %v", decoded, err)
				}
			}
		})
	}
}
