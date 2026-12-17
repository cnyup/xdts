package resources

import (
	"encoding/json"
	"testing"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestCommandIdentityIsAssignedByManager(t *testing.T) {
	catalog := NewCatalog()
	command := &runtimev1alpha1.Command{Id: "command-1", NodeId: "node-1", Action: "test-source", Status: "PENDING"}
	doc, err := catalog.Encode("commands", command)
	if err != nil {
		t.Fatal(err)
	}
	if got := doc.(*apiv1alpha1.Command).GetId(); got != command.Id {
		t.Fatalf("command ID = %q, want %q", got, command.Id)
	}
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.Decode(&runtimev1alpha1.Request{Resource: "commands", Action: "create", Body: body}); err == nil {
		t.Fatal("command create accepted a supplied ID")
	}
	doc.(*apiv1alpha1.Command).Id = ""
	body, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	input, err := catalog.Decode(&runtimev1alpha1.Request{Resource: "commands", Action: "create", Body: body})
	if err != nil {
		t.Fatal(err)
	}
	if input.Name != command.NodeId || input.Value.(*runtimev1alpha1.Command).GetId() != "" {
		t.Fatalf("unexpected command input: %+v", input)
	}
}
