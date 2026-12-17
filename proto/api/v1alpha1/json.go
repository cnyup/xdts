// JSON adapters project the generated resource messages at the HTTP boundary.
package v1alpha1

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// MarshalJSON encodes Node in the HTTP resource representation.
func (v *Node) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *Node) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes NodeSpec in the HTTP resource representation.
func (v *NodeSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *NodeSpec) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes NodeList in the HTTP resource representation.
func (v *NodeList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *NodeList) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes DataSource in the HTTP resource representation.
func (v *DataSource) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *DataSource) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes DataSourceSpec in the HTTP resource representation.
func (v *DataSourceSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *DataSourceSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes DataSourceList in the HTTP resource representation.
func (v *DataSourceList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *DataSourceList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes TableConfig in the HTTP resource representation.
func (v *TableConfig) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *TableConfig) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes Channel in the HTTP resource representation.
func (v *Channel) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *Channel) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes ChannelSpec in the HTTP resource representation.
func (v *ChannelSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ChannelSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ChannelList in the HTTP resource representation.
func (v *ChannelList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ChannelList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes Pipeline in the HTTP resource representation.
func (v *Pipeline) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *Pipeline) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes PipelineSpec in the HTTP resource representation.
func (v *PipelineSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *PipelineSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes PipelineList in the HTTP resource representation.
func (v *PipelineList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *PipelineList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes Mapping in the HTTP resource representation.
func (v *Mapping) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *Mapping) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes MappingSpec in the HTTP resource representation.
func (v *MappingSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *MappingSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes MappingList in the HTTP resource representation.
func (v *MappingList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *MappingList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes AlarmRule in the HTTP resource representation.
func (v *AlarmRule) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *AlarmRule) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes AlarmRuleSpec in the HTTP resource representation.
func (v *AlarmRuleSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *AlarmRuleSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes AlarmRuleList in the HTTP resource representation.
func (v *AlarmRuleList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *AlarmRuleList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ConsistencyCheck in the HTTP resource representation.
func (v *ConsistencyCheck) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ConsistencyCheck) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ConsistencyCheckSpec in the HTTP resource representation.
func (v *ConsistencyCheckSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ConsistencyCheckSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ConsistencyCheckList in the HTTP resource representation.
func (v *ConsistencyCheckList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ConsistencyCheckList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes User in the HTTP resource representation.
func (v *User) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *User) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes UserSpec in the HTTP resource representation.
func (v *UserSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *UserSpec) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes UserList in the HTTP resource representation.
func (v *UserList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *UserList) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes Command in the HTTP resource representation.
func (v *Command) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *Command) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes CommandSpec in the HTTP resource representation.
func (v *CommandSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *CommandSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes CommandList in the HTTP resource representation.
func (v *CommandList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *CommandList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NodeStatus in the HTTP resource representation.
func (v *NodeStatus) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *NodeStatus) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes PipelineStatus in the HTTP resource representation.
func (v *PipelineStatus) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *PipelineStatus) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes CommandStatus in the HTTP resource representation.
func (v *CommandStatus) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *CommandStatus) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes PipelineParametersSpec in the HTTP resource representation.
func (v *PipelineParametersSpec) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(v)
}

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *PipelineParametersSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ColumnPair in the HTTP resource representation.
func (v *ColumnPair) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ColumnPair) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes Position in the HTTP resource representation.
func (v *Position) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *Position) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes SystemInfo in the HTTP resource representation.
func (v *SystemInfo) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *SystemInfo) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes MetadataResult in the HTTP resource representation.
func (v *MetadataResult) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *MetadataResult) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes FullSyncProgress in the HTTP resource representation.
func (v *FullSyncProgress) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *FullSyncProgress) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes TableMetadata in the HTTP resource representation.
func (v *TableMetadata) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *TableMetadata) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ColumnMetadata in the HTTP resource representation.
func (v *ColumnMetadata) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ColumnMetadata) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NotificationReceiver in the HTTP resource representation.
func (v *NotificationReceiver) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *NotificationReceiver) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NotificationReceiverSpec in the HTTP resource representation.
func (v *NotificationReceiverSpec) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(v)
}

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *NotificationReceiverSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NotificationReceiverStatus in the HTTP resource representation.
func (v *NotificationReceiverStatus) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(v)
}

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *NotificationReceiverStatus) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NotificationReceiverList in the HTTP resource representation.
func (v *NotificationReceiverList) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(v)
}

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *NotificationReceiverList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes Script in the HTTP resource representation.
func (v *Script) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *Script) UnmarshalJSON(data []byte) error { return resourceJSONOptions().Unmarshal(data, v) }

// MarshalJSON encodes ScriptSpec in the HTTP resource representation.
func (v *ScriptSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ScriptSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ScriptList in the HTTP resource representation.
func (v *ScriptList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the HTTP resource representation.
func (v *ScriptList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes LoginRequest in its JSON representation.
func (v *LoginRequest) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *LoginRequest) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes AlarmStateRequest in its JSON representation.
func (v *AlarmStateRequest) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *AlarmStateRequest) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ChannelStateRequest in its JSON representation.
func (v *ChannelStateRequest) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *ChannelStateRequest) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes OperationResult in its JSON representation.
func (v *OperationResult) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *OperationResult) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes ErrorResponse in its JSON representation.
func (v *ErrorResponse) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *ErrorResponse) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes MetricTotalsResponse in its JSON representation.
func (v *MetricTotalsResponse) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *MetricTotalsResponse) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NotificationDestination in its JSON representation.
func (x *NotificationDestination) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(x)
}

// UnmarshalJSON strictly decodes the message JSON representation.
func (x *NotificationDestination) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, x)
}

// MarshalJSON encodes NotificationDestinationStatus in its JSON representation.
func (v *NotificationDestinationStatus) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(v)
}

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *NotificationDestinationStatus) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NotificationConfigurationSpec in its JSON representation.
func (v *NotificationConfigurationSpec) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(v)
}

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *NotificationConfigurationSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NotificationConfigurationStatus in its JSON representation.
func (v *NotificationConfigurationStatus) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(v)
}

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *NotificationConfigurationStatus) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes NotificationConfiguration in its JSON representation.
func (x *NotificationConfiguration) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(x)
}

// UnmarshalJSON strictly decodes the message JSON representation.
func (x *NotificationConfiguration) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, x)
}

// MarshalJSON encodes AlarmNotificationSpec in its JSON representation.
func (v *AlarmNotificationSpec) MarshalJSON() ([]byte, error) {
	return resourceJSONOptions().Marshal(v)
}

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *AlarmNotificationSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes AlarmNotification in its JSON representation.
func (v *AlarmNotification) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *AlarmNotification) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes a nested table rule.
func (v *MappingRuleSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON strictly decodes a nested table rule.
func (v *MappingRuleSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes a custom role.
func (v *AccessRole) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON decodes a custom role.
func (v *AccessRole) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes a custom role specification.
func (v *AccessRoleSpec) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON decodes a custom role specification.
func (v *AccessRoleSpec) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

// MarshalJSON encodes a page of custom roles.
func (v *AccessRoleList) MarshalJSON() ([]byte, error) { return resourceJSONOptions().Marshal(v) }

// UnmarshalJSON decodes a page of custom roles.
func (v *AccessRoleList) UnmarshalJSON(data []byte) error {
	return resourceJSONOptions().Unmarshal(data, v)
}

func resourceJSONOptions() valuev1alpha1.JSONOptions {
	return valuev1alpha1.JSONOptions{NativeSQL: true, OmitEmpty: func(field protoreflect.FieldDescriptor) bool {
		return proto.GetExtension(field.Options(), E_OmitEmpty).(bool)
	}, RawJSON: func(field protoreflect.FieldDescriptor) bool {
		return proto.GetExtension(field.Options(), E_RawJson).(bool)
	}}
}
