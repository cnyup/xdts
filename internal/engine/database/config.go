// Package database owns datasource driver configuration and a single worker's
// SQL connection cache. It does not own pipeline or checkpoint state.
package database

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	gomysql "github.com/go-sql-driver/mysql"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

func (c *Config) parsePropertyDuration(value string) (time.Duration, error) {
	duration, err := time.ParseDuration(value)
	if err != nil || duration < time.Millisecond || duration > time.Hour {
		return 0, errors.New("datasource timeout must be between 1ms and 1h")
	}
	return duration, nil
}

func (c *Config) parsePropertyBool(value string) (bool, error) {
	if value != "true" && value != "false" {
		return false, errors.New("datasource boolean property must be true or false")
	}
	return value == "true", nil
}

// Config owns the driver options and resources resolved for one
// datasource. It is prepared before SQL or binlog connections consume it.
type Config struct{ *gomysql.Config }

// AtomicReceiptSchemaProperty names the optional InnoDB receipt schema.
const AtomicReceiptSchemaProperty = "atomic_receipt_schema"

// AtomicReceiptGCProperty enables collection of acknowledged incremental receipts.
const AtomicReceiptGCProperty = "atomic_receipt_gc"

// AtomicCommandReceiptGCProperty enables collection of snapshot and key command receipts.
const AtomicCommandReceiptGCProperty = "atomic_receipt_command_gc"

func AtomicReceiptGCEnabled(source *corev1alpha1.DataSource) bool {
	return source.GetProperties()[AtomicReceiptGCProperty] == "true"
}

func AtomicCommandReceiptGCEnabled(source *corev1alpha1.DataSource) bool {
	return AtomicReceiptGCEnabled(source) && source.GetProperties()[AtomicCommandReceiptGCProperty] == "true"
}

func (c *Config) configure(source *corev1alpha1.DataSource) error {
	port := source.Port
	if port == 0 {
		port = 3306
	}
	c.User, c.Passwd = source.Username, source.Password
	c.Net, c.Addr = "tcp", net.JoinHostPort(source.Host, strconv.FormatInt(port, 10))
	// ParseTime is disabled so SQL time values remain textual.
	c.ParseTime, c.ClientFoundRows, c.Loc = false, true, time.UTC
	c.Timeout, c.ReadTimeout, c.WriteTimeout = 10*time.Second, 30*time.Second, 30*time.Second
	c.Params = map[string]string{"charset": "utf8mb4", "time_zone": "'+00:00'"}
	if source.Charset != "" {
		if !metav1.ValidIdentifier(source.Charset) || len(source.Charset) > 64 {
			return errors.New("invalid datasource character encoding")
		}
		c.Params["charset"] = source.Charset
	}
	if source.Tls {
		c.TLSConfig = "true"
	}
	for key, value := range source.Properties {
		switch key {
		case AtomicReceiptSchemaProperty:
			if !metav1.ValidIdentifier(value) || len(value) > 64 || value != strings.ToLower(value) {
				return errors.New("atomic_receipt_schema requires a lowercase MySQL schema name")
			}
		case AtomicReceiptGCProperty:
			enabled, err := c.parsePropertyBool(value)
			if err != nil || enabled && source.Properties[AtomicReceiptSchemaProperty] == "" {
				return errors.New("atomic_receipt_gc must be true or false and requires atomic_receipt_schema when enabled")
			}
		case AtomicCommandReceiptGCProperty:
			enabled, err := c.parsePropertyBool(value)
			if err != nil || enabled && !AtomicReceiptGCEnabled(source) {
				return errors.New("atomic_receipt_command_gc must be true or false and requires atomic_receipt_gc when enabled")
			}
		case "timeout", "readTimeout", "writeTimeout":
			duration, err := c.parsePropertyDuration(value)
			if err != nil {
				return err
			}
			switch key {
			case "timeout":
				c.Timeout = duration
			case "readTimeout":
				c.ReadTimeout = duration
			case "writeTimeout":
				c.WriteTimeout = duration
			}
		case "tls":
			enabled, err := c.parsePropertyBool(value)
			if err != nil || source.Tls && !enabled {
				return errors.New("invalid datasource tls property")
			}
			c.TLSConfig = value
		case "loc":
			if err := c.loadLocation(value); err != nil {
				return err
			}
		case "charset", "collation":
			if !metav1.ValidIdentifier(value) || len(value) > 64 {
				return errors.New("invalid datasource character encoding property")
			}
			if key == "charset" {
				if source.Charset != "" && !strings.EqualFold(source.Charset, value) {
					return errors.New("datasource charset conflicts with driver property")
				}
				c.Params["charset"] = value
			} else {
				c.Collation = value
			}
		default:
			return errors.New("unsupported mysql datasource property")
		}
	}
	return nil
}

func (c *Config) loadLocation(value string) error {
	if value == "" || value == "Local" || len(value) > 128 || strings.ContainsAny(value, "'\"\\\x00\r\n") {
		return errors.New("invalid datasource location property")
	}
	location, err := time.LoadLocation(value)
	if err != nil {
		return errors.New("invalid datasource location property")
	}
	c.Loc = location
	// ParseTime stays false. Set the SQL session zone as well so string
	// TIMESTAMP values agree with the binlog decoder's explicit zone.
	zone := value
	if value == "UTC" {
		zone = "+00:00"
	}
	c.Params["time_zone"] = "'" + zone + "'"
	return nil
}

// writeTimeoutConn carries the SQL driver's write timeout to the independent
// replication connection, whose client does not expose it during construction.
type writeTimeoutConn struct {
	net.Conn
	timeout time.Duration
}

// Write applies the configured deadline before replication data is sent.
func (c *writeTimeoutConn) Write(value []byte) (int, error) {
	if err := c.Conn.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(value)
}

// ConfigureBinlog copies the SQL transport and time semantics into a replication connection.
func (c *Config) ConfigureBinlog(cfg *replication.BinlogSyncerConfig, host string) {
	cfg.ReadTimeout = c.ReadTimeout
	cfg.HeartbeatPeriod = min(10*time.Second, c.ReadTimeout/3)
	cfg.Charset = c.Params["charset"]
	cfg.TimestampStringLocation = c.Loc
	if c.TLSConfig == "true" {
		cfg.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host}
	}
	dialer := &net.Dialer{Timeout: c.Timeout}
	writeTimeout := c.WriteTimeout
	cfg.Dialer = func(ctx context.Context, network, address string) (net.Conn, error) {
		connection, err := dialer.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &writeTimeoutConn{Conn: connection, timeout: writeTimeout}, nil
	}
}

// ValidateSource uses an owned configuration for driver options and
// resolved resources. It never includes a supplied value in an error.
func ValidateSource(source *corev1alpha1.DataSource) error {
	_, err := NewConfig(source)
	return err
}

// NewConfig prepares independent driver options for a MySQL SQL or binlog connection.
func NewConfig(source *corev1alpha1.DataSource) (*Config, error) {
	cfg := &Config{Config: gomysql.NewConfig()}
	if err := cfg.configure(source); err != nil {
		return nil, err
	}
	return cfg, nil
}
