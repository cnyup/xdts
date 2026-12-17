package node

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	metav1 "xdts.io/mysql/proto/meta/v1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// LogWriter forwards filtered JSON log records to the node's bounded mailbox.
func (n *runtimeOwner) LogWriter() io.Writer { return logWriter{node: n} }

type logWriter struct{ node *runtimeOwner }

// Write copies each complete JSON record into the bounded owner mailbox. It
// never waits for P2P and never invokes slog, avoiding recursive log failures.
func (w logWriter) Write(body []byte) (int, error) {
	if len(body) > 64<<10 {
		w.node.logLoss.drop()
		return len(body), nil
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(body)), "\n") {
		if line == "" {
			continue
		}
		var fields map[string]any
		decoder := json.NewDecoder(strings.NewReader(line))
		decoder.UseNumber()
		if decoder.Decode(&fields) != nil || fields == nil {
			continue
		}
		var trailing any
		if decoder.Decode(&trailing) != io.EOF {
			continue
		}
		record := &telemetryv1alpha1.LogRecord{Id: metav1.NewID(), NodeId: w.node.config.GetId(), Level: "INFO", Message: "node log", Fields: make(map[string]string), At: metav1.Timestamp(time.Now().UTC())}
		for key, value := range fields {
			lower := strings.TrimPrefix(strings.ToLower(key), "@")
			if sensitiveLogKey(lower) {
				continue
			}
			switch lower {
			case "msg", "message":
				record.Message = fmt.Sprint(value)
			case "level":
				record.Level = strings.ToUpper(fmt.Sprint(value))
			case "pipeline_id":
				record.PipelineId = fmt.Sprint(value)
			case "time", "timestamp":
				if timestamp, ok := value.(string); ok {
					record.Fields["occurred_at"] = timestamp
					// A time that Go reads and a protobuf timestamp cannot hold (year 0) would make the record
					// impossible to encode; it keeps the time it was received, and the time as written.
					if at, err := time.Parse(time.RFC3339Nano, timestamp); err == nil && timestamppb.New(at).CheckValid() == nil {
						record.At = metav1.Timestamp(at.UTC())
						record.Fields["occurred_at"] = metav1.Time(record.At).Format(time.RFC3339Nano)
					}
				}
			default:
				cleaned := cleanLogValue(value, 0)
				if structured, ok := cleaned.(map[string]any); ok {
					if len(structured) == 0 {
						continue
					}
				}
				switch cleaned.(type) {
				case map[string]any, []any:
					if encoded, err := json.Marshal(cleaned); err == nil {
						record.Fields[key] = string(encoded)
					}
				default:
					record.Fields[key] = fmt.Sprint(cleaned)
				}
			}
		}
		// Keep the final eighth of the mailbox for high severity events.
		if record.Level != "WARN" && record.Level != "ERROR" && record.Level != "FATAL" && w.node.logs.Len() >= w.node.logs.Cap()-w.node.logs.Cap()/8 {
			w.node.logLoss.drop()
			continue
		}
		if w.node.logs.Push(record) != nil {
			w.node.logLoss.drop()
		}
	}
	return len(body), nil
}

var logKeyNormalizer = strings.NewReplacer("_", "", "-", "", ".", "")

func sensitiveLogKey(key string) bool {
	key = strings.ToLower(key)
	compact := logKeyNormalizer.Replace(key)
	if strings.Contains(compact, "rawvalue") || strings.HasSuffix(compact, "dsn") || strings.Contains(compact, "connectionstring") || strings.Contains(compact, "privatekey") {
		return true
	}
	return strings.Contains(key, "password") || strings.Contains(key, "token") || strings.Contains(key, "secret") || strings.Contains(key, "credential") || key == "authorization" || key == "dsn" || key == "connection_string" || key == "private_key" || key == "api_key" || key == "access_key" || key == "signing_key" || key == "encryption_key"
}

// cleanLogValue preserves structured groups and arrays when preparing log fields.
func cleanLogValue(value any, depth int) any {
	if depth > 8 {
		return "[maximum log depth]"
	}
	switch nested := value.(type) {
	case map[string]any:
		cleaned := make(map[string]any, len(nested))
		for key, item := range nested {
			if !sensitiveLogKey(key) {
				cleaned[key] = cleanLogValue(item, depth+1)
			}
		}
		return cleaned
	case []any:
		cleaned := make([]any, len(nested))
		for i, item := range nested {
			cleaned[i] = cleanLogValue(item, depth+1)
		}
		return cleaned
	default:
		return value
	}
}

// maxLogBatch bounds how many queued log records one owner turn publishes.
const maxLogBatch = 256
