package resources

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"

	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Identity reads the explicit ID field of a domain resource without JSON conversion.
func Identity(value any) (string, bool) {
	item := reflect.ValueOf(value)
	if item.Kind() == reflect.Pointer && !item.IsNil() {
		item = item.Elem()
	}
	if item.Kind() != reflect.Struct {
		return "", false
	}
	field := item.FieldByName("Id")
	if !field.IsValid() || field.Kind() != reflect.String {
		return "", false
	}
	return field.String(), true
}

// UniqueIDs rejects malformed and duplicate identities using the collection rule.
func UniqueIDs[T any](values []T) error {
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		id, ok := Identity(value)
		if !ok || !metav1.ValidID(id) || seen[id] {
			return fmt.Errorf("invalid or duplicate resource id")
		}
		seen[id] = true
	}
	return nil
}

// EditList returns updated membership and a decoded value without changing the
// caller's input. The owner supplies the created identity and applies the result.
func EditList[T any](list []T, req *runtimev1alpha1.Request, createdID string) ([]T, T, error) {
	var zero T
	if req.Method == http.MethodPost && req.Id != "" {
		return list, zero, errors.New("resource creation requires collection path")
	}
	index := -1
	for i, item := range list {
		if id, ok := Identity(item); ok && id == req.Id {
			index = i
			break
		}
	}
	if req.Method == http.MethodDelete {
		if index < 0 {
			return list, zero, errors.New("resource not found")
		}
		return append(list[:index:index], list[index+1:]...), zero, nil
	}
	if req.Method != http.MethodPost && req.Method != http.MethodPut {
		return list, zero, errors.New("method not allowed")
	}
	if req.Method == http.MethodPut && index < 0 {
		return list, zero, errors.New("resource not found")
	}
	var document map[string]json.RawMessage
	if err := json.Unmarshal(req.Body, &document); err != nil || document == nil {
		return list, zero, errors.New("request must be a JSON object")
	}
	var id string
	if value, ok := document["id"]; ok && json.Unmarshal(value, &id) != nil {
		return list, zero, errors.New("invalid resource id")
	}
	if req.Method == http.MethodPut {
		if id != "" && id != req.Id {
			return list, zero, errors.New("resource id cannot change")
		}
		id = req.Id
	} else if id == "" {
		id = createdID
	}
	if !metav1.ValidID(id) {
		return list, zero, errors.New("invalid resource id")
	}
	for _, item := range list {
		if existing, ok := Identity(item); req.Method == http.MethodPost && ok && existing == id {
			return list, zero, errors.New("resource id already exists")
		}
	}
	var value T
	if err := DecodeStrict(req.Body, &value); err != nil {
		return list, zero, err
	}
	field := reflect.ValueOf(&value).Elem()
	if field.Kind() == reflect.Pointer && !field.IsNil() {
		field = field.Elem()
	}
	if field.Kind() != reflect.Struct || !field.FieldByName("Id").IsValid() || field.FieldByName("Id").Kind() != reflect.String {
		return list, zero, errors.New("unsupported resource identity")
	}
	field.FieldByName("Id").SetString(id)
	list = slices.Clone(list)
	if index >= 0 {
		list[index] = value
	} else {
		list = append(list, value)
	}
	return list, value, nil
}

// ReadSnapshot selects one domain collection or identity from a caller-owned
// public snapshot. Returned values borrow that snapshot until encoded by the owner.
func ReadSnapshot(snapshot *runtimev1alpha1.Snapshot, resource, id string) (any, bool) {
	collections := map[string]any{
		"scripts": snapshot.Scripts, "roles": snapshot.Roles,
		"nodes": snapshot.Nodes, "sources": snapshot.Sources, "channels": snapshot.Channels,
		"pipelines": snapshot.Pipelines, "mappings": snapshot.Mappings, "users": snapshot.Users,
		"statuses": snapshot.Statuses, "metrics": snapshot.Metrics, "logs": snapshot.Logs,
		"commands": snapshot.Commands, "audit": snapshot.Audit,
		"alarm-rules": snapshot.AlarmRules, "notification-receivers": snapshot.NotificationReceivers, "alarms": snapshot.Alarms,
		"consistency-checks": snapshot.ConsistencyChecks, "consistency-states": snapshot.ConsistencyStates, "consistency-results": snapshot.ConsistencyResults,
	}
	collection, ok := collections[resource]
	if !ok || id == "" {
		return collection, ok
	}
	values := reflect.ValueOf(collection)
	if values.Kind() != reflect.Slice {
		return nil, false
	}
	for i := range values.Len() {
		value := values.Index(i).Interface()
		if identity, ok := Identity(value); ok && identity == id {
			return value, true
		}
	}
	return nil, false
}
