package v1alpha1

import (
	"time"

	"google.golang.org/protobuf/proto"
)

const (
	// KindManagerConfiguration identifies manager bootstrap files.
	KindManagerConfiguration = "ManagerConfiguration"
	// KindNodeConfiguration identifies node bootstrap files.
	KindNodeConfiguration = "NodeConfiguration"
)

// Public returns a destination with credential presence but no credential values.
func (x *NotificationReceiver) Public() *NotificationReceiver {
	if x == nil {
		return nil
	}
	r := proto.Clone(x).(*NotificationReceiver)
	r.Configured = r.Url != "" || r.Configured
	r.Signed = r.Secret != "" || r.Signed
	r.Url, r.Secret = "", ""
	return r
}

// PublishTimeoutDuration parses the P2P publish timeout from its JSON value.
func (x *P2PConfiguration) PublishTimeoutDuration() time.Duration {
	if x == nil {
		return 0
	}
	duration, _ := time.ParseDuration(x.GetPublishTimeout())
	return duration
}

// SessionTTLDuration parses the manager session lifetime from its JSON value.
func (x *ManagerBootstrap) SessionTTLDuration() time.Duration {
	if x == nil {
		return 0
	}
	duration, _ := time.ParseDuration(x.GetSessionTTL())
	return duration
}

// HeartbeatTimeoutDuration parses the manager heartbeat timeout from its JSON value.
func (x *ManagerBootstrap) HeartbeatTimeoutDuration() time.Duration {
	if x == nil {
		return 0
	}
	duration, _ := time.ParseDuration(x.GetHeartbeatTimeout())
	return duration
}

// HistoryRetentionDuration parses how long the manager keeps the logs, metrics and alarms of its
// history from its JSON value. Zero keeps them for good.
func (x *ManagerBootstrap) HistoryRetentionDuration() time.Duration {
	if x == nil {
		return 0
	}
	duration, _ := time.ParseDuration(x.GetHistoryRetention())
	return duration
}

// HeartbeatIntervalDuration parses the node heartbeat interval from its JSON value.
func (x *NodeBootstrap) HeartbeatIntervalDuration() time.Duration {
	if x == nil {
		return 0
	}
	duration, _ := time.ParseDuration(x.GetHeartbeatInterval())
	return duration
}
