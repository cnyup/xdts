package resources

import (
	"encoding/json"
	"errors"
	"reflect"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Input owns a decoded domain value and its dispatch target.
// Observed fields are absent and must be restored by the manager owner.
type Input struct {
	Value any
	Name  string
}

// Decode strictly validates a resource and copies only spec into its domain type.
func (c *Catalog) Decode(req *runtimev1alpha1.Request) (Input, error) {
	entry, ok := c.byName[req.Resource]
	if !ok {
		return Input{}, errors.New("unsupported resource")
	}
	document := reflect.New(entry.documentType)
	if err := DecodeStrict(req.Body, document.Interface()); err != nil {
		return Input{}, err
	}
	value := document.Elem()
	name := req.Id
	if req.Resource == "commands" {
		name = ""
	}
	if err := validateMeta(value.FieldByName("ApiVersion").String(), value.FieldByName("Kind").String(), entry.Kind); err != nil {
		return Input{}, err
	}
	domain := reflect.New(entry.domainType).Elem()
	if entry.domainType.Kind() == reflect.Pointer {
		domain = reflect.New(entry.domainType.Elem())
	}
	fields := domain
	if fields.Kind() == reflect.Pointer {
		fields = fields.Elem()
	}
	spec := value.FieldByName("Spec")
	if spec.IsNil() {
		return Input{}, errors.New("resource spec must be an object")
	}
	spec = spec.Elem()
	fields.FieldByName("Id").SetString(name)
	if err := copyValue(domain, spec); err != nil {
		return Input{}, err
	}
	name = fields.FieldByName("Id").String()
	switch req.Resource {
	case "channels":
		fields.FieldByName("Status").SetString(spec.FieldByName("State").String())
	case "commands":
		if value.FieldByName("Id").String() != "" {
			return Input{}, errors.New("command names are assigned by manager")
		}
		nodeID := fields.FieldByName("NodeId").String()
		if req.Id != "" && nodeID != "" && nodeID != req.Id {
			return Input{}, errors.New("command node must match the endpoint")
		}
		if req.Id != "" {
			nodeID = req.Id
			fields.FieldByName("NodeId").SetString(nodeID)
		}
		if !metav1.ValidID(nodeID) {
			return Input{}, errors.New("command node is required")
		}
		name = nodeID
	}
	if req.Action == "create" && req.Resource != "commands" {
		name = ""
	}
	return Input{Value: domain.Interface(), Name: name}, nil
}

// Encode copies a domain value into its public spec/status document and redacts credentials.
func (c *Catalog) Encode(resource string, source any) (any, error) {
	entry, ok := c.byName[resource]
	if !ok {
		return nil, errors.New("unsupported resource")
	}
	if reflect.TypeOf(source) != entry.domainType {
		return nil, errors.New("unexpected resource value")
	}
	switch value := source.(type) {
	case *corev1alpha1.Node:
		source = value.Public()
	case *corev1alpha1.DataSource:
		source = value.Public()
	case *corev1alpha1.User:
		source = value.Public()
	case *corev1alpha1.NotificationReceiver:
		source = value.Public()
	}
	document := reflect.New(entry.documentType).Elem()
	document.FieldByName("ApiVersion").SetString(apiv1alpha1.APIVersion)
	document.FieldByName("Kind").SetString(entry.Kind)
	spec := document.FieldByName("Spec")
	spec.Set(reflect.New(spec.Type().Elem()))
	spec = spec.Elem()
	if err := copyValue(spec, reflect.ValueOf(source)); err != nil {
		return nil, err
	}
	switch value := source.(type) {
	case *corev1alpha1.Node:
		status := &apiv1alpha1.NodeStatus{Phase: value.Status, ConfigRevision: value.ConfigRevision}
		if err := copyValue(reflect.ValueOf(&status.LastSeen).Elem(), reflect.ValueOf(value.LastSeen)); err != nil {
			return nil, err
		}
		if value.System != nil {
			status.System = &apiv1alpha1.SystemInfo{}
			if err := copyFields(status.System, value.System); err != nil {
				return nil, err
			}
		}
		document.FieldByName("Status").Set(reflect.ValueOf(status))
	case *corev1alpha1.NotificationReceiver:
		document.FieldByName("Status").Set(reflect.ValueOf(&apiv1alpha1.NotificationReceiverStatus{Configured: value.Configured, Signed: value.Signed}))
	case *corev1alpha1.Channel:
		spec.FieldByName("State").SetString(value.Status)
	case *corev1alpha1.Pipeline:
		document.FieldByName("Status").Set(reflect.ValueOf(&apiv1alpha1.PipelineStatus{CheckpointInitialized: value.CheckpointInitialized, PositionEpoch: value.GetParameters().GetPositionEpoch()}))
	case *runtimev1alpha1.Command:
		document.FieldByName("Id").SetString(value.Id)
		status := &apiv1alpha1.CommandStatus{Phase: value.Status, Message: value.Message}
		if err := copyFields(status, value); err != nil {
			return nil, err
		}
		document.FieldByName("Status").Set(reflect.ValueOf(status))
	}
	return document.Addr().Interface(), nil
}

// EncodeRead maps an encoded domain response using the catalog's single type definition.
func (c *Catalog) EncodeRead(resource string, body []byte, list bool) (any, error) {
	entry, ok := c.byName[resource]
	if !ok {
		return nil, errors.New("unsupported resource")
	}
	if !list {
		value := reflect.New(entry.domainType)
		if err := json.Unmarshal(body, value.Interface()); err != nil {
			return nil, err
		}
		return c.Encode(resource, value.Elem().Interface())
	}
	values := reflect.New(reflect.SliceOf(entry.domainType))
	if err := json.Unmarshal(body, values.Interface()); err != nil {
		return nil, err
	}
	items := make([]any, 0, values.Elem().Len())
	for i := range values.Elem().Len() {
		document, err := c.Encode(resource, values.Elem().Index(i).Interface())
		if err != nil {
			return nil, err
		}
		items = append(items, document)
	}
	return entry.encodeList(items), nil
}

func (e entry) encodeList(items []any) any {
	document := reflect.New(e.listType)
	fields := document.Elem()
	fields.FieldByName("ApiVersion").SetString(apiv1alpha1.APIVersion)
	fields.FieldByName("Kind").SetString(e.Kind + "List")
	fields.FieldByName("Metadata").Set(reflect.ValueOf(&metav1.ListMeta{}))
	values := fields.FieldByName("Items")
	values.Set(reflect.MakeSlice(values.Type(), len(items), len(items)))
	for i, item := range items {
		values.Index(i).Set(reflect.ValueOf(item))
	}
	return document.Interface()
}

func validateMeta(version, resourceKind string, kind string) error {
	if version != apiv1alpha1.APIVersion || resourceKind != kind {
		return errors.New("resource apiVersion and kind must match the endpoint")
	}
	return nil
}
