package mysql

import (
	"encoding/base64"
	"fmt"
	"reflect"
	"strings"

	"gorm.io/gorm"
	"xdts.io/mysql/internal/credential"
)

type keyCheck struct {
	ID    int
	Proof []byte
}

// TableName identifies the manager credential key check table.
func (keyCheck) TableName() string { return "xdts_credential_version" }

var secretModels = []Row{&NodeRow{}, &UserRow{}, &DataSourceRow{}, &CredentialRow{}, &NotificationReceiverRow{}, &AlarmNotificationRow{}, &OutboundMessageRow{}, &ConfigurationRevisionRow{}}

// migrateSecrets is called inside the existing schema lock. A missing marker
// denotes the previous plaintext layout. Never fall back to plaintext on reads.
func (r *Repository) migrateSecrets(tx *gorm.DB) error {
	var version []keyCheck
	if err := tx.Limit(1).Find(&version).Error; err != nil {
		return err
	}
	if len(version) != 0 {
		if version[0].ID != 1 {
			return credential.ErrAuthentication
		}
		_, err := r.key.Open("manager/check", version[0].Proof)
		return err
	}
	for _, model := range secretModels {
		values := reflect.New(reflect.SliceOf(reflect.TypeOf(model)))
		if err := tx.Unscoped().Find(values.Interface()).Error; err != nil {
			return err
		}
		for i := 0; i < values.Elem().Len(); i++ {
			row := values.Elem().Index(i).Interface().(Row)
			if err := r.transformSecrets(row, true); err != nil {
				return err
			}
			if err := tx.Unscoped().Model(model).Where("record_key = ?", row.ormBase().RecordKey).
				Select("*").Omit("ID", "RecordKey").UpdateColumns(row).Error; err != nil {
				return err
			}
		}
	}
	return tx.Create(&keyCheck{ID: 1, Proof: r.key.Seal("manager/check", nil)}).Error
}

// Never mutate the actor's committed baseline or pending row plan.
func (r *Repository) encryptedCopy(row Row) (Row, error) {
	switch row.(type) {
	case *NodeRow, *DataSourceRow, *UserRow, *CredentialRow, *NotificationReceiverRow, *AlarmNotificationRow, *OutboundMessageRow, *ConfigurationRevisionRow:
		copy := row.DeepCopyRow()
		return copy, r.transformSecrets(copy, true)
	}
	return row, nil
}

func (r *Repository) transformSecrets(row Row, encrypt bool) error {
	prefix := row.TableName() + "\x00" + row.ormBase().RecordKey + "\x00"
	var err error
	field := func(name string, value *string) {
		if err != nil || *value == "" {
			return
		}
		if encrypt {
			*value = "v1." + base64.RawStdEncoding.EncodeToString(r.key.Seal(prefix+name, []byte(*value)))
			return
		}
		raw, ok := strings.CutPrefix(*value, "v1.")
		blob, decodeErr := base64.RawStdEncoding.DecodeString(raw)
		if !ok || decodeErr != nil {
			err = credential.ErrAuthentication
			return
		}
		var plain []byte
		plain, err = r.key.Open(prefix+name, blob)
		*value = string(plain)
	}
	switch v := row.(type) {
	case *NodeRow:
		field("token", &v.Token)
	case *UserRow:
		field("password", &v.Password)
	case *DataSourceRow:
		field("password", &v.Password)
	case *CredentialRow:
		field("secret", &v.Secret)
	case *NotificationReceiverRow:
		field("url", &v.URL)
		field("secret", &v.Secret)
	case *AlarmNotificationRow:
		if v.Receiver != nil {
			field("url", &v.Receiver.Url)
			field("secret", &v.Receiver.Secret)
		}
	case *OutboundMessageRow:
		if encrypt {
			v.Body = r.key.Seal(prefix+"body", v.Body)
		} else {
			v.Body, err = r.key.Open(prefix+"body", v.Body)
		}
	case *ConfigurationRevisionRow:
		if v.Config == nil {
			return nil
		}
		field("token", &v.Config.Token)
		for i, pair := range v.Config.Pairs {
			if pair.GetSource() != nil {
				field(fmt.Sprintf("source/%d", i), &pair.Source.Password)
			}
			if pair.GetTarget() != nil {
				field(fmt.Sprintf("target/%d", i), &pair.Target.Password)
			}
		}
	}
	return err
}
