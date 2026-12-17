package state

import (
	"encoding/json"
	"time"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// State is the durable manager model. Only the Manager owner may mutate it;
// repositories use it synchronously and workers receive independent values.
// +k8s:deepcopy-gen=true
type State struct {
	NotificationOutbox []AlarmNotification                       `json:"notification_outbox"`
	MetricTotals       map[string]*telemetryv1alpha1.Metric      `json:"metric_totals"`
	MetricTotalsSince  time.Time                                 `json:"metric_totals_since"`
	Schema             int                                       `json:"schema"`
	Snapshot           *runtimev1alpha1.Snapshot                 `json:"snapshot"`
	NodeSecrets        map[string]string                         `json:"node_secrets"`
	NodeCertificates   map[string]string                         `json:"node_certificates"`
	NodeEnrollments    map[string]string                         `json:"node_enrollments"`
	UserSecrets        map[string]string                         `json:"user_secrets"`
	PipelineSecrets    map[string]string                         `json:"pipeline_secrets"`
	Outbox             []OutboundMessage                         `json:"outbox"`
	ReportIDs          []string                                  `json:"report_ids"`
	ReportProgress     map[string]ReportProgress                 `json:"report_progress"`
	Configurations     []*runtimev1alpha1.PipelineConfigRevision `json:"configurations"`
	Actions            []ManagementActionRecord                  `json:"actions"`
	StatusOrder        map[string]StatusReportOrder              `json:"status_order"`
	Sessions           map[string]UserSession                    `json:"sessions"`
}

// ReportProgress is the committed high-water mark of one Node report stream.
// +k8s:deepcopy-gen=true
type ReportProgress struct {
	Sequence uint64 `json:"sequence"`
	Digest   string `json:"digest"`
}

// StatusReportOrder retains the latest accepted status generation for a node.
// +k8s:deepcopy-gen=true
type StatusReportOrder struct {
	Epoch      uint64    `json:"epoch"`
	Generation uint64    `json:"generation"`
	Origin     time.Time `json:"origin"`
}

// OutboundMessage stores an encoded node publication and its durable dispatch claim.
// +k8s:deepcopy-gen=true
type OutboundMessage struct {
	DispatchToken string    `json:"dispatch_token,omitempty"`
	DispatchUntil time.Time `json:"dispatch_until"`
	AwaitConfig   bool      `json:"await_config,omitempty"`
	AcceptedAt    time.Time `json:"accepted_at"`
	ID            string    `json:"id"`
	Route         string    `json:"route"`
	Body          []byte    `json:"body"`
	NodeID        string    `json:"node_id"`
	Revision      uint64    `json:"revision"`
	Kind          string    `json:"kind"`
}

// UserSession binds a hashed session token to a user and its expiry.
// +k8s:deepcopy-gen=true
type UserSession struct {
	UserID  string    `json:"user_id"`
	Expires time.Time `json:"expires"`
}

// ManagementActionRecord retains an action response for idempotent retries.
// +k8s:deepcopy-gen=true
type ManagementActionRecord struct {
	ID       string          `json:"id"`
	Digest   string          `json:"digest"`
	Response json.RawMessage `json:"response"`
	Status   int             `json:"status"`
}

// AlarmNotification stores an independent receiver snapshot and a bounded delivery claim.
// +k8s:deepcopy-gen=true
type AlarmNotification struct {
	ID            string                               `json:"id"`
	Receiver      *apiv1alpha1.NotificationDestination `json:"receiver"`
	Message       *apiv1alpha1.AlarmNotificationSpec   `json:"message"`
	RetryLimit    int                                  `json:"retry_limit"`
	Attempts      int                                  `json:"attempts"`
	Status        string                               `json:"status"`
	NextAttemptAt time.Time                            `json:"next_attempt_at"`
	DispatchToken string                               `json:"dispatch_token"`
	DispatchUntil time.Time                            `json:"dispatch_until"`
	LastError     string                               `json:"last_error"`
}
