package mysql

// NotificationReceiverRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type NotificationReceiverRow struct {
	RowBase
	ResourceID  string `gorm:"type:varbinary(80);not null;uniqueIndex"`
	Name        string `gorm:"type:varbinary(63);not null;uniqueIndex"`
	Kind        string `gorm:"type:varchar(32);not null"`
	URL         string `gorm:"type:text;not null"`
	Secret      string `gorm:"type:text"`
	Default     bool   `gorm:"not null"`
	Description string `gorm:"type:text"`
}

// TableName selects the independent alarm destinations table.
func (*NotificationReceiverRow) TableName() string { return "xdts_notification_receiver" }

// ScriptRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ScriptRow struct {
	RowBase
	ResourceID  string `gorm:"type:varbinary(80);not null;uniqueIndex"`
	NameKey     string `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Name        string `gorm:"type:varchar(512);not null"`
	Description string `gorm:"type:text"`
	Script      string `gorm:"type:longtext;not null"`
	TimeoutMS   int    `gorm:"not null"`
}

// TableName selects the reusable Lua processors table.
func (*ScriptRow) TableName() string { return "xdts_script" }
