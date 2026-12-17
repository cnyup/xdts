package mysql

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"xdts.io/mysql/internal/iproto"
	statemodel "xdts.io/mysql/internal/manager/state"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const storageVersion = 4

func nameKey(name string) string { return strings.ToLower(strings.TrimSpace(name)) }

func compositeKey(parts ...string) string {
	data, _ := json.Marshal(parts)
	return string(data)
}

// copyFields copies identically typed domain fields. Callers assign SQL keys and resource IDs separately.
func copyFields(destination, source any) error {
	dst, src := reflect.ValueOf(destination).Elem(), reflect.ValueOf(source)
	if dst.Kind() == reflect.Pointer {
		if dst.IsNil() {
			dst.Set(reflect.New(dst.Type().Elem()))
		}
		dst = dst.Elem()
	}
	if src.Kind() == reflect.Pointer {
		src = src.Elem()
	}
	for i := range dst.NumField() {
		field := dst.Type().Field(i)
		if !field.IsExported() || field.Anonymous {
			continue
		}
		from, to := src.FieldByName(field.Name), dst.Field(i)
		if !from.IsValid() {
			for j := range src.NumField() {
				if strings.EqualFold(src.Type().Field(j).Name, field.Name) {
					from = src.Field(j)
					break
				}
			}
		}
		if !from.IsValid() {
			continue
		}
		if from.Type() == reflect.TypeFor[*timestamppb.Timestamp]() && to.Type() == reflect.TypeFor[*time.Time]() {
			from = reflect.ValueOf(metav1.Time(from.Interface().(*timestamppb.Timestamp)))
		}
		if from.Type() == reflect.TypeFor[*time.Time]() && to.Type() == reflect.TypeFor[*timestamppb.Timestamp]() {
			residual := src.FieldByName(field.Name + "Nanosecond").Uint()
			if residual >= 1000 || from.IsNil() && residual != 0 {
				return errors.New("invalid manager timestamp remainder")
			}
			if !from.IsNil() {
				instant := from.Interface().(*time.Time).UTC()
				if instant.Year() < 1000 || instant.Year() > 9999 || instant.Nanosecond()%1000 != 0 {
					return errors.New("invalid manager timestamp column")
				}
				to.Set(reflect.ValueOf(metav1.Timestamp(instant.Add(time.Duration(residual)))))
			}
			continue
		}
		if from.Type() == reflect.TypeFor[time.Time]() && to.Type() == reflect.TypeFor[*time.Time]() {
			instant := from.Interface().(time.Time)
			if !instant.IsZero() {
				if instant.Year() < 1000 || instant.Year() > 9999 {
					return errors.New("manager timestamp is outside MySQL range")
				}
				stored := instant.UTC().Truncate(time.Microsecond)
				to.Set(reflect.ValueOf(&stored))
				dst.FieldByName(field.Name + "Nanosecond").SetUint(uint64(instant.Nanosecond() % 1000))
			}
			continue
		}
		if from.Type() == reflect.TypeFor[*time.Time]() && to.Type() == reflect.TypeFor[time.Time]() {
			residual := src.FieldByName(field.Name + "Nanosecond").Uint()
			if residual >= 1000 || from.IsNil() && residual != 0 {
				return errors.New("invalid manager timestamp remainder")
			}
			if !from.IsNil() {
				instant := from.Interface().(*time.Time).UTC()
				if instant.Year() < 1000 || instant.Year() > 9999 || instant.Nanosecond()%1000 != 0 {
					return errors.New("invalid manager timestamp column")
				}
				to.Set(reflect.ValueOf(instant.Add(time.Duration(residual))))
			}
			continue
		}
		if from.Type() == to.Type() {
			to.Set(from)
			continue
		}
		if from.CanInt() && to.CanInt() {
			if to.OverflowInt(from.Int()) {
				return errors.New("manager integer exceeds field bounds")
			}
			to.SetInt(from.Int())
		}
	}
	return nil
}

func metricDigest(metric *telemetryv1alpha1.Metric) (string, error) {
	metric = iproto.CloneMessage(metric)
	data, err := json.Marshal(metric)
	if err != nil {
		return "", errors.New("encode manager metric key failed")
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

func encodeOwnedRows(state statemodel.State) ([]Row, error) {
	return encodeBorrowedRows(*state.DeepCopy(), nil)
}

// metricEncoding is the stored form of one telemetry metric. Metrics are
// immutable after they are appended to the snapshot, so their digest and
// encoded row are reusable for as long as the owner keeps the same pointer.
type metricEncoding struct {
	digest string
	row    *MetricRow
}

// metricEncodingCache memoizes metric encodings by pointer identity. It is
// owned by the Manager owner's Save path and is never shared across goroutines.
// Holding the pointer as the key keeps it alive, so an address cannot be reused
// for a different metric while its entry exists; every encode drops entries
// whose metric left the snapshot.
type metricEncodingCache struct {
	entries map[*telemetryv1alpha1.Metric]metricEncoding
}

func newMetricEncodingCache() *metricEncodingCache {
	return &metricEncodingCache{entries: make(map[*telemetryv1alpha1.Metric]metricEncoding)}
}

// encodeBorrowedRows reads state in the owner's synchronous Save call.
// Rows temporarily borrow nested values and must go straight to Repository.planRowChanges,
// which owns every changed row before retaining it in a plan or committed cache.
func encodeBorrowedRows(state statemodel.State, cache *metricEncodingCache) ([]Row, error) {
	if state.Schema != 1 {
		return nil, errors.New("unsupported manager state schema")
	}
	for key, progress := range state.ReportProgress {
		if err := progress.Validate(key); err != nil {
			return nil, err
		}
	}
	for _, err := range []error{
		statemodel.ValidateUniqueNames(state.Snapshot.NotificationReceivers, func(value *corev1alpha1.NotificationReceiver) string { return value.Name }, "notification receiver"),
		statemodel.ValidateUniqueNames(state.Snapshot.Mappings, func(value *corev1alpha1.Mapping) string { return value.Name }, "mapping"),
		statemodel.ValidateUniqueNames(state.Snapshot.Scripts, func(value *corev1alpha1.Script) string { return value.Name }, "script"),
		statemodel.ValidateUniqueNames(state.Snapshot.Nodes, func(value *corev1alpha1.Node) string { return value.Name }, "node"),
		statemodel.ValidateUniqueNames(state.Snapshot.Sources, func(value *corev1alpha1.DataSource) string { return value.Name }, "data source"),
		statemodel.ValidateUniqueNames(state.Snapshot.Channels, func(value *corev1alpha1.Channel) string { return value.Name }, "channel"),
		statemodel.ValidateUniqueNames(state.Snapshot.Pipelines, func(value *corev1alpha1.Pipeline) string { return value.Name }, "pipeline"),
	} {
		if err != nil {
			return nil, err
		}
	}
	var rows []Row
	seen := make(map[string]bool)
	var encodeErr error
	add := func(row Row, value any, id, key string) {
		if encodeErr != nil {
			return
		}
		if key == "" || len(key) > 512 || seen[row.TableName()+"\x00"+key] {
			encodeErr = errors.New("invalid or duplicate manager record key")
			return
		}
		seen[row.TableName()+"\x00"+key] = true
		if value != nil {
			encodeErr = copyFields(row, value)
			if encodeErr != nil {
				return
			}
		}
		if id != "" {
			reflect.ValueOf(row).Elem().FieldByName("ResourceID").SetString(id)
		}
		row.ormBase().RecordKey = key
		rows = append(rows, row)
	}
	// Rows borrow from the owner's snapshot; planRowChanges deep-copies every
	// row it retains, so cloning the whole snapshot on each save is unnecessary.
	s := state.Snapshot
	for _, value := range s.NotificationReceivers {
		add(&NotificationReceiverRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.Scripts {
		add(&ScriptRow{NameKey: nameKey(value.Name)}, value, value.Id, value.Id)
	}
	for _, value := range s.Nodes {
		add(&NodeRow{NameKey: nameKey(value.Name)}, value, value.Id, value.Id)
	}
	for _, value := range s.Sources {
		add(&DataSourceRow{NameKey: nameKey(value.Name)}, value, value.Id, value.Id)
	}
	for _, value := range s.Channels {
		add(&ChannelRow{NameKey: nameKey(value.Name)}, value, value.Id, value.Id)
	}
	for _, value := range s.Pipelines {
		add(&PipelineRow{NameKey: nameKey(value.Name)}, value, value.Id, value.Id)
	}
	for _, value := range s.Mappings {
		add(&MappingRow{NameKey: nameKey(value.Name)}, value, value.Id, value.Id)
	}
	for _, value := range s.AlarmRules {
		add(&AlarmRuleRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.ConsistencyChecks {
		add(&ConsistencyCheckRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.ConsistencyStates {
		add(&ConsistencyStateRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.ConsistencyResults {
		add(&ConsistencyResultRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.Roles {
		add(&AccessRoleRow{NameKey: nameKey(value.Name)}, value, value.Id, value.Id)
	}
	for _, value := range s.Users {
		add(&UserRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.Statuses {
		add(&NodeStatusRow{}, value, "", compositeKey(value.NodeId, value.PipelineId, value.Stage))
	}
	occurrences := make(map[string]int)
	var retained map[*telemetryv1alpha1.Metric]metricEncoding
	if cache != nil {
		retained = make(map[*telemetryv1alpha1.Metric]metricEncoding, len(s.Metrics))
	}
	for i, value := range s.Metrics {
		var encoded metricEncoding
		cached := false
		if cache != nil && i < len(state.Snapshot.Metrics) {
			encoded, cached = cache.entries[state.Snapshot.Metrics[i]]
		}
		if !cached {
			digest, err := metricDigest(value)
			if err != nil {
				return nil, err
			}
			// The cached template outlives this save, so it must not borrow.
			value = iproto.CloneMessage(value)
			row := &MetricRow{}
			if err := copyFields(row, value); err != nil {
				return nil, err
			}
			encoded = metricEncoding{digest: digest, row: row}
		}
		if retained != nil && i < len(state.Snapshot.Metrics) {
			retained[state.Snapshot.Metrics[i]] = encoded
		}
		occurrences[encoded.digest]++
		key := encoded.digest + ":" + strconv.Itoa(occurrences[encoded.digest])
		// The plan copies each row before assigning SQL identities, so the cached
		// template is only read here; a shallow copy carries this occurrence's key.
		row := *encoded.row
		add(&row, nil, "", key)
	}
	if cache != nil {
		cache.entries = retained
	}
	for _, key := range sortedKeys(state.MetricTotals) {
		value := iproto.CloneMessage(state.MetricTotals[key])
		if key != statemodel.MetricStreamKey(value) || !value.Counters().Valid() || value.Cumulative != nil || !statemodel.ValidUUID(value.CounterEpoch) || value.CounterSequence == 0 || !slices.Contains([]string{"select", "extract", "transform", "load", "dry-run"}, strings.ToLower(value.Stage)) {
			return nil, errors.New("invalid cumulative metric storage key")
		}
		add(&MetricTotalRow{}, value, "", key)
	}
	for _, value := range s.Logs {
		add(&LogRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.Alarms {
		add(&AlarmRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.Commands {
		add(&CommandRow{}, value, value.Id, value.Id)
	}
	for _, value := range s.Audit {
		add(&AuditRow{}, value, value.Id, value.Id)
	}
	for _, secrets := range []struct {
		kind   string
		values map[string]string
	}{{"node", state.NodeSecrets}, {"node_certificate", state.NodeCertificates}, {"node_enrollment", state.NodeEnrollments}, {"user", state.UserSecrets}, {"pipeline", state.PipelineSecrets}} {
		for _, key := range sortedKeys(secrets.values) {
			add(&CredentialRow{Kind: secrets.kind, ResourceID: key, Secret: secrets.values[key]}, nil, "", compositeKey(secrets.kind, key))
		}
	}
	for _, value := range state.NotificationOutbox {
		add(&AlarmNotificationRow{}, value, value.ID, value.ID)
	}
	for _, value := range state.Outbox {
		add(&OutboundMessageRow{}, value, value.ID, value.ID)
	}
	for _, value := range state.ReportIDs {
		add(&ReportIDRow{ReportID: value}, nil, "", value)
	}
	for _, value := range state.Configurations {
		add(&ConfigurationRevisionRow{PipelineID: value.Config.Pipeline.Id}, value, "", compositeKey(strconv.FormatUint(value.Revision, 10), value.Config.Pipeline.Id))
	}
	for _, value := range state.Actions {
		add(&ManagementActionRow{}, value, value.ID, value.ID)
	}
	for _, key := range sortedKeys(state.StatusOrder) {
		add(&StatusReportOrderRow{StatusKey: key}, state.StatusOrder[key], "", key)
	}
	for _, key := range sortedKeys(state.Sessions) {
		value := state.Sessions[key]
		if err := value.Validate(key); err != nil {
			return nil, err
		}
		add(&UserSessionRow{TokenHash: key}, value, "", key)
	}
	meta := &ManagerMetadataRow{StorageVersion: storageVersion, StateSchema: state.Schema, Revision: s.Revision}
	if err := copyFields(meta, state); err != nil {
		return nil, err
	}
	add(meta, nil, "", "manager")
	if encodeErr != nil {
		return nil, encodeErr
	}
	return rows, nil
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func decodeValue[T any](source any, resourceID string) (T, error) {
	var value T
	if err := copyFields(&value, source); err != nil {
		return value, err
	}
	if resourceID != "" {
		fields := reflect.ValueOf(&value).Elem()
		if fields.Kind() == reflect.Pointer {
			fields = fields.Elem()
		}
		field := fields.FieldByName("Id")
		if !field.IsValid() {
			field = fields.FieldByName("ID")
		}
		field.SetString(resourceID)
	}
	return value, nil
}

func appendDecoded[T any](destination *[]T, source any, resourceID string) error {
	value, err := decodeValue[T](source, resourceID)
	if err == nil {
		*destination = append(*destination, value)
	}
	return err
}

func decodeRows(rows []Row) (statemodel.State, error) {
	state := statemodel.State{
		Snapshot: statemodel.NewSnapshot(), NodeSecrets: map[string]string{}, UserSecrets: map[string]string{}, PipelineSecrets: map[string]string{}, StatusOrder: map[string]statemodel.StatusReportOrder{},
		Outbox: []statemodel.OutboundMessage{}, ReportIDs: []string{}, Configurations: []*runtimev1alpha1.PipelineConfigRevision{}, Actions: []statemodel.ManagementActionRecord{},
	}
	state.Sessions = make(map[string]statemodel.UserSession)
	keys := make(map[string]bool, len(rows))
	metaFound := false
	for _, source := range rows {
		if source == nil || reflect.ValueOf(source).Kind() != reflect.Pointer || reflect.ValueOf(source).IsNil() || source.ormBase() == nil {
			return statemodel.State{}, errors.New("invalid manager row type")
		}
		base := source.ormBase()
		key := source.TableName() + "\x00" + base.RecordKey
		if base.RecordKey == "" || len(base.RecordKey) > 512 || keys[key] {
			return statemodel.State{}, errors.New("invalid or duplicate manager record key")
		}
		keys[key] = true
		var err error
		switch row := source.(type) {
		case *NotificationReceiverRow:
			err = appendDecoded(&state.Snapshot.NotificationReceivers, row, row.ResourceID)
		case *ScriptRow:
			if row.NameKey != nameKey(row.Name) {
				return statemodel.State{}, errors.New("invalid script name key")
			}
			err = appendDecoded(&state.Snapshot.Scripts, row, row.ResourceID)
		case *NodeRow:
			if row.NameKey != nameKey(row.Name) {
				return statemodel.State{}, errors.New("invalid manager name key")
			}
			err = appendDecoded(&state.Snapshot.Nodes, row, row.ResourceID)
		case *DataSourceRow:
			if row.NameKey != nameKey(row.Name) {
				return statemodel.State{}, errors.New("invalid manager name key")
			}
			err = appendDecoded(&state.Snapshot.Sources, row, row.ResourceID)
		case *ChannelRow:
			if row.NameKey != nameKey(row.Name) {
				return statemodel.State{}, errors.New("invalid manager name key")
			}
			err = appendDecoded(&state.Snapshot.Channels, row, row.ResourceID)
		case *PipelineRow:
			if row.NameKey != nameKey(row.Name) {
				return statemodel.State{}, errors.New("invalid manager name key")
			}
			err = appendDecoded(&state.Snapshot.Pipelines, row, row.ResourceID)
		case *MappingRow:
			if row.NameKey != nameKey(row.Name) {
				return statemodel.State{}, errors.New("invalid manager name key")
			}
			err = appendDecoded(&state.Snapshot.Mappings, row, row.ResourceID)
		case *AlarmRuleRow:
			err = appendDecoded(&state.Snapshot.AlarmRules, row, row.ResourceID)
		case *ConsistencyCheckRow:
			err = appendDecoded(&state.Snapshot.ConsistencyChecks, row, row.ResourceID)
		case *ConsistencyStateRow:
			err = appendDecoded(&state.Snapshot.ConsistencyStates, row, row.ResourceID)
		case *ConsistencyResultRow:
			err = appendDecoded(&state.Snapshot.ConsistencyResults, row, row.ResourceID)
		case *AccessRoleRow:
			if row.NameKey != nameKey(row.Name) {
				return statemodel.State{}, errors.New("invalid manager role name key")
			}
			err = appendDecoded(&state.Snapshot.Roles, row, row.ResourceID)
		case *UserRow:
			err = appendDecoded(&state.Snapshot.Users, row, row.ResourceID)
		case *NodeStatusRow:
			err = appendDecoded(&state.Snapshot.Statuses, row, "")
		case *MetricRow:
			err = appendDecoded(&state.Snapshot.Metrics, row, "")
		case *MetricTotalRow:
			var value = &telemetryv1alpha1.Metric{}
			value, err = decodeValue[*telemetryv1alpha1.Metric](row, "")
			if state.MetricTotals == nil {
				state.MetricTotals = make(map[string]*telemetryv1alpha1.Metric)
			}
			state.MetricTotals[row.RecordKey] = iproto.CloneMessage(value)
		case *LogRow:
			err = appendDecoded(&state.Snapshot.Logs, row, row.ResourceID)
		case *AlarmRow:
			err = appendDecoded(&state.Snapshot.Alarms, row, row.ResourceID)
		case *CommandRow:
			err = appendDecoded(&state.Snapshot.Commands, row, row.ResourceID)
		case *AuditRow:
			err = appendDecoded(&state.Snapshot.Audit, row, row.ResourceID)
		case *CredentialRow:
			switch row.Kind {
			case "node":
				state.NodeSecrets[row.ResourceID] = row.Secret
			case "node_certificate":
				if state.NodeCertificates == nil {
					state.NodeCertificates = make(map[string]string)
				}
				state.NodeCertificates[row.ResourceID] = row.Secret
			case "node_enrollment":
				if state.NodeEnrollments == nil {
					state.NodeEnrollments = make(map[string]string)
				}
				state.NodeEnrollments[row.ResourceID] = row.Secret
			case "user":
				state.UserSecrets[row.ResourceID] = row.Secret
			case "pipeline":
				state.PipelineSecrets[row.ResourceID] = row.Secret
			default:
				return statemodel.State{}, errors.New("invalid manager credential kind")
			}
		case *AlarmNotificationRow:
			err = appendDecoded(&state.NotificationOutbox, row, row.ResourceID)
		case *OutboundMessageRow:
			err = appendDecoded(&state.Outbox, row, row.ResourceID)
		case *ReportIDRow:
			state.ReportIDs = append(state.ReportIDs, row.ReportID)
		case *ConfigurationRevisionRow:
			if row.PipelineID != row.Config.Pipeline.Id {
				return statemodel.State{}, errors.New("invalid manager configuration pipeline key")
			}
			err = appendDecoded(&state.Configurations, row, "")
		case *ManagementActionRow:
			err = appendDecoded(&state.Actions, row, row.ResourceID)
		case *StatusReportOrderRow:
			var value statemodel.StatusReportOrder
			value, err = decodeValue[statemodel.StatusReportOrder](row, "")
			state.StatusOrder[row.StatusKey] = value
		case *UserSessionRow:
			var value statemodel.UserSession
			value, err = decodeValue[statemodel.UserSession](row, "")
			if err == nil {
				err = value.Validate(row.TokenHash)
			}
			state.Sessions[row.TokenHash] = value
		case *ManagerMetadataRow:
			if metaFound || row.RecordKey != "manager" || row.StorageVersion != storageVersion || row.StateSchema != 1 {
				return statemodel.State{}, errors.New("unsupported manager storage metadata")
			}
			metaFound, state.Schema, state.Snapshot.Revision = true, row.StateSchema, row.Revision
			err = copyFields(&state, row)
		default:
			return statemodel.State{}, errors.New("unknown manager row type")
		}
		if err != nil {
			return statemodel.State{}, err
		}
	}
	if !metaFound {
		return statemodel.State{}, errors.New("missing manager storage metadata")
	}
	// Recompute every logical key from the decoded domain state, rejecting rows
	// whose claimed key would overwrite or hide a different record on the next save.
	canonical, err := encodeOwnedRows(state)
	if err != nil {
		return statemodel.State{}, err
	}
	if len(canonical) != len(rows) {
		return statemodel.State{}, errors.New("inconsistent manager row count")
	}
	for _, row := range canonical {
		if !keys[row.TableName()+"\x00"+row.ormBase().RecordKey] {
			return statemodel.State{}, errors.New("inconsistent manager logical record key")
		}
	}
	return *state.DeepCopy(), nil
}
