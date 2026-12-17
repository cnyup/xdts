package manager

import (
	"encoding/json"
	"net/http"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/resources"
	"xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (m *Manager) dispatchAPIRequest(input *runtimev1alpha1.Request, expected *uint64) (*runtimev1alpha1.Response, bool) {
	catalog := m.catalog
	if catalog == nil {
		catalog = resources.NewCatalog()
		m.catalog = catalog
	}
	versioned := input.ApiVersion != ""
	if versioned && input.ApiVersion != v1alpha1.APIVersion {
		return resources.Failure(http.StatusBadRequest, "unsupported API version"), false
	}
	if input.Resource == "discovery" && versioned {
		if err := resources.EmptyActionBody(input.Body); err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error()), false
		}
		return catalog.Discovery(input.Action), false
	}
	req := iproto.CloneMessage(input)
	req.ApiVersion, req.Action = "", ""
	if versioned && input.Resource == "login" {
		return m.dispatchRequest(req, expected)
	}
	if _, ok := m.authenticatedUser(req); !ok {
		return resources.Failure(http.StatusUnauthorized, "authentication required"), false
	}
	if input.Resource == "session" || input.Resource == "logout" {
		if input.Resource == "session" {
			req.Method = http.MethodGet
		}
		response, mutated := m.dispatchRequest(req, expected)
		if versioned && response.Error == "" {
			if input.Resource == "logout" {
				return resources.VersionedSuccess(http.StatusOK), mutated
			}
			var user = &corev1alpha1.User{}
			if err := json.Unmarshal(response.Body, &user); err != nil {
				return resources.Failure(http.StatusInternalServerError, "session encoding failed"), false
			}
			value, err := catalog.Encode("users", user)
			if err != nil {
				return resources.Failure(http.StatusInternalServerError, "session encoding failed"), false
			}
			return resources.Success(http.StatusOK, value), mutated
		}
		return response, mutated
	}
	if !versioned {
		switch input.Action {
		case "list", "get", "status":
			req.Method = http.MethodGet
		case "update":
			req.Method = http.MethodPut
		case "delete":
			req.Method = http.MethodDelete
		case "create", "":
			req.Method = http.MethodPost
		default:
			req.Resource += "/" + input.Action
		}
		return m.dispatchRequest(req, expected)
	}
	descriptor, ok := catalog.Describe(input.Resource)
	if !ok {
		return resources.Failure(http.StatusNotFound, "resource not found"), false
	}
	req.Resource = descriptor.DomainResource
	switch input.Action {
	case "list", "get", "status":
		if err := resources.EmptyActionBody(input.Body); err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error()), false
		}
		if input.Action == "list" && input.Id != "" || input.Action != "list" && input.Id == "" || input.Action == "status" && !descriptor.Status {
			return resources.Failure(http.StatusNotFound, "resource action not found"), false
		}
		req.Method = http.MethodGet
	case "create", "update":
		if input.Action == "create" && (!descriptor.Create || input.Id != "") || input.Action == "update" && (!descriptor.Update || input.Id == "") {
			return resources.Failure(http.StatusMethodNotAllowed, "resource action not supported"), false
		}
		var err error
		req.Body, req.Id, err = m.decodeResourceInput(input)
		if err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error()), false
		}
		req.Method = http.MethodPost
		if input.Action == "update" {
			req.Method = http.MethodPut
		}
		if input.Resource == "commands" {
			req.Resource = "nodes/commands"
		}
	case "delete":
		if !descriptor.Delete || input.Id == "" {
			return resources.Failure(http.StatusMethodNotAllowed, "resource action not supported"), false
		}
		if err := resources.EmptyActionBody(input.Body); err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error()), false
		}
		req.Method = http.MethodDelete
	case "force-delete":
		if input.Resource != "nodes" || !descriptor.Delete || input.Id == "" {
			return resources.Failure(http.StatusNotFound, "resource action not found"), false
		}
		if err := resources.EmptyActionBody(input.Body); err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error()), false
		}
		req.Resource = "nodes/force-delete"
		req.Method = http.MethodPost
	case "state":
		if input.Resource != "channels" || input.Id == "" {
			return resources.Failure(http.StatusNotFound, "resource action not found"), false
		}
		channelInput := iproto.CloneMessage(input)
		channelInput.Action = "update"
		decoded, err := catalog.Decode(channelInput)
		if err != nil {
			return resources.Failure(http.StatusBadRequest, "invalid channel state resource"), false
		}
		req.Resource = "channels/state"
		req.Body, _ = json.Marshal(&v1alpha1.ChannelStateRequest{Status: decoded.Value.(*corev1alpha1.Channel).Status})
	case "deployment":
		if input.Resource != "nodes" || input.Id == "" {
			return resources.Failure(http.StatusNotFound, "resource action not found"), false
		}
		req.Resource = "nodes/deployment"
		req.Method = http.MethodPost
	case "reset-credentials":
		if input.Resource != "nodes" || input.Id == "" {
			return resources.Failure(http.StatusNotFound, "resource action not found"), false
		}
		req.Resource = "nodes/reset-credentials"
		req.Method = http.MethodPost
	case "repair":
		if input.Resource != "consistency-checks" || input.Id == "" {
			return resources.Failure(http.StatusNotFound, "resource action not found"), false
		}
		if len(input.Body) > 0 {
			var fields map[string]json.RawMessage
			if err := resources.DecodeStrict(input.Body, &fields); err != nil || fields == nil {
				return resources.Failure(http.StatusBadRequest, "repair body must be a JSON object"), false
			}
			for key := range fields {
				if key != "tables" && key != "deleteExtra" {
					return resources.Failure(http.StatusBadRequest, "invalid repair request fields"), false
				}
			}
			if value, ok := fields["deleteExtra"]; ok {
				fields["delete_extra"] = value
				delete(fields, "deleteExtra")
			}
			req.Body, _ = json.Marshal(fields)
		}
		req.Resource = "consistency-checks/repair"
		req.Method = http.MethodPost
	case "run":
		if input.Resource != "consistency-checks" || input.Id == "" {
			return resources.Failure(http.StatusNotFound, "resource action not found"), false
		}
		if err := resources.EmptyActionBody(input.Body); err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error()), false
		}
		req.Resource = "consistency-checks/run"
		req.Method = http.MethodPost
	case "commands":
		if input.Resource != "nodes" || input.Id == "" {
			return resources.Failure(http.StatusNotFound, "resource action not found"), false
		}
		commandInput := iproto.CloneMessage(input)
		commandInput.Resource, commandInput.Action = "commands", "create"
		var err error
		req.Body, _, err = m.decodeResourceInput(commandInput)
		if err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error()), false
		}
		req.Resource = "nodes/commands"
	default:
		return resources.Failure(http.StatusNotFound, "resource action not found"), false
	}
	response, mutated := m.dispatchRequest(req, expected)
	if response.Error != "" {
		return response, mutated
	}
	if input.Action == "deployment" {
		return response, mutated
	}
	if input.Action == "delete" || input.Action == "force-delete" || input.Action == "reset-credentials" || input.Action == "run" || input.Action == "repair" {
		return resources.VersionedSuccess(int(response.Status)), mutated
	}

	resource := input.Resource
	if input.Action == "commands" {
		resource = "commands"
	}
	value, err := catalog.EncodeRead(resource, response.Body, input.Action == "list")
	if err != nil {
		return resources.Failure(http.StatusInternalServerError, "resource encoding failed"), mutated
	}
	return resources.Success(int(response.Status), value), mutated
}

// decodeResourceInput restores observed pipeline fields only inside the owner,
// after strict spec decoding and before the domain write path sees the value.
func (m *Manager) decodeResourceInput(input *runtimev1alpha1.Request) ([]byte, string, error) {
	decoded, err := m.catalog.Decode(input)
	if err != nil {
		return nil, "", err
	}
	if input.Resource == "pipelines" && input.Action == "update" {
		value := decoded.Value.(*corev1alpha1.Pipeline)
		if value.Parameters == nil {
			value.Parameters = &corev1alpha1.PipelineParameters{}
		}
		for _, current := range m.state.Snapshot.Pipelines {
			if current.Id == input.Id {
				value.CheckpointInitialized = current.CheckpointInitialized
				value.Parameters.PositionEpoch = current.GetParameters().GetPositionEpoch()
				break
			}
		}
		decoded.Value = iproto.CloneMessage(value)
	}
	body, err := json.Marshal(decoded.Value)
	return body, decoded.Name, err
}
