package p2p

// Every mutable coordination record is owned by a database transaction. Peer
// processes retain only immutable session IDs and independently owned replies.
type coordinateLockRow struct {
	ID      int    `gorm:"primaryKey"`
	Version uint64 `gorm:"not null"`
}

// TableName maps the row to xdts_p2p_lock.
func (coordinateLockRow) TableName() string { return "xdts_p2p_lock" }

type directoryVersionRow struct {
	ID      int    `gorm:"primaryKey"`
	Version uint64 `gorm:"not null"`
}

// TableName maps the row to xdts_p2p_directory_version.
func (directoryVersionRow) TableName() string { return "xdts_p2p_directory_version" }

type peerRow struct {
	ID          string `gorm:"primaryKey;size:180"`
	Session     string `gorm:"size:64;not null"`
	Endpoint    string `gorm:"size:2048;not null"`
	Secret      string `gorm:"size:64;not null"`
	Expires     int64  `gorm:"not null;index"`
	Certificate string `gorm:"size:64;not null"`
	Profile     []byte `gorm:"type:mediumblob"`
}

// TableName maps the row to xdts_p2p_peer.
func (peerRow) TableName() string { return "xdts_p2p_peer" }

type bindingRow struct {
	ID      string `gorm:"primaryKey;size:64"`
	Queue   string `gorm:"size:180;not null;index"`
	Peer    string `gorm:"size:180;not null;index"`
	Session string `gorm:"size:64;not null"`
	Keys    []byte `gorm:"type:blob;not null"`
	Expires int64  `gorm:"not null;index"`
}

// TableName maps the row to xdts_p2p_binding.
func (bindingRow) TableName() string { return "xdts_p2p_binding" }

type leaseRow struct {
	Name             string `gorm:"primaryKey;size:200"`
	ID               string `gorm:"size:64;not null"`
	Peer             string `gorm:"size:180;not null"`
	Session          string `gorm:"size:64;not null"`
	Generation       uint64 `gorm:"not null"`
	Expires          int64  `gorm:"not null"`
	RecoveredThrough uint64 `gorm:"not null"`
}

// TableName maps the row to xdts_p2p_lease.
func (leaseRow) TableName() string { return "xdts_p2p_lease" }

type journalRow struct {
	Sequence uint64 `gorm:"primaryKey;autoIncrement"`
	Pipeline string `gorm:"size:128;not null;index"`
	Body     []byte `gorm:"type:mediumblob;not null"`
}

// TableName maps the row to xdts_p2p_control.
func (journalRow) TableName() string { return "xdts_p2p_control" }

type controlReceiptRow struct {
	Digest   string `gorm:"primaryKey;size:64"`
	Pipeline string `gorm:"size:128;not null;index"`
	Sequence uint64 `gorm:"not null"`
}

// TableName maps the row to xdts_p2p_control_receipt.
func (controlReceiptRow) TableName() string { return "xdts_p2p_control_receipt" }

type checkpointRow struct {
	Pipeline string `gorm:"primaryKey;size:128"`
	Through  uint64 `gorm:"not null"`
	Floor    uint64 `gorm:"not null"`
	Body     []byte `gorm:"type:mediumblob;not null"`
}

// TableName maps the row to xdts_p2p_checkpoint.
func (checkpointRow) TableName() string { return "xdts_p2p_checkpoint" }

type cursorRow struct {
	ID          string `gorm:"primaryKey;size:64"`
	Peer        string `gorm:"size:180;not null;index"`
	Pipeline    string `gorm:"size:128;not null;index"`
	Sequence    uint64 `gorm:"not null"`
	SeedThrough uint64 `gorm:"not null"`
	SeedBody    []byte `gorm:"type:mediumblob"`
}

// TableName maps the row to xdts_p2p_cursor.
func (cursorRow) TableName() string { return "xdts_p2p_cursor" }

type networkRow struct {
	ID          string `gorm:"primaryKey;size:180"`
	Certificate string `gorm:"size:64;not null"`
	Body        []byte `gorm:"type:mediumblob;not null"`
}

// TableName maps the row to xdts_p2p_network.
func (networkRow) TableName() string { return "xdts_p2p_network" }

type reportRow struct {
	Sequence uint64 `gorm:"primaryKey;autoIncrement"`
	ID       string `gorm:"size:64;not null;uniqueIndex"`
	Route    string `gorm:"size:180;not null"`
	Body     []byte `gorm:"type:longblob;not null"`
	Class    string `gorm:"size:32;not null;index"`
	Version  uint64 `gorm:"not null"`
	At       int64  `gorm:"not null"`
}

// TableName maps the row to xdts_p2p_report.
func (reportRow) TableName() string { return "xdts_p2p_report" }

type reportStreamRow struct {
	ID     int    `gorm:"primaryKey"`
	NodeID string `gorm:"size:180;not null"`
	Stream string `gorm:"size:80;not null"`
	Ack    uint64 `gorm:"not null"`
	// Bytes tracks estimated spool storage and is recalculated at startup.
	Bytes int64 `gorm:"not null;default:0"`
}

// TableName maps the row to xdts_p2p_report_stream.
func (reportStreamRow) TableName() string { return "xdts_p2p_report_stream" }

// reportReceiptRow outlives the body: runtime outbox and P2P storage have
// separate commits, so an acknowledged envelope may be handed over again.
type reportReceiptRow struct {
	ID       string `gorm:"primaryKey;size:64"`
	Digest   string `gorm:"size:64;not null"`
	Sequence uint64 `gorm:"not null;index"`
}

// TableName maps the row to xdts_p2p_report_receipt.
func (reportReceiptRow) TableName() string { return "xdts_p2p_report_receipt" }
