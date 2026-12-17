package engine

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

var errPartialJSON = errors.New("PARTIAL_JSON_INVALID: incomplete JSON image or invalid diff vector")

// decodeRows preserves all PARTIAL_JSON operations. go-mysql v1.17 returns only the first.
// Decode an additional view of the same rows with length-prefixed JSON cells
// exposed as blobs, keeping the width of the partial-column bitmap intact.
// No shared TABLE_MAP_EVENT is modified.
func decodeRows(event *replication.RowsEvent, raw []byte) (err error) {
	defer func() {
		if recover() != nil {
			err = errPartialJSON
		}
	}()
	pos, err := event.DecodeHeader(raw)
	if err != nil {
		return err
	}
	if err = event.DecodeData(pos, raw); err != nil {
		return err
	}
	if event.Version != 2 || event.Type() != replication.EnumRowsEventTypeUnknown {
		return nil
	}
	if len(event.Rows)%2 != 0 {
		return errPartialJSON
	}
	var blobs *replication.RowsEvent
	for i := 1; i < len(event.Rows); i += 2 {
		for col, cell := range event.Rows[i] {
			if _, ok := cell.(*replication.JsonDiff); !ok {
				continue
			}
			if blobs == nil {
				copyEvent := *event
				table := *event.Table
				table.ColumnType = slices.Clone(table.ColumnType)
				for k, t := range table.ColumnType {
					if t == mysql.MYSQL_TYPE_JSON {
						table.ColumnType[k] = mysql.MYSQL_TYPE_BLOB
						// JsonColumnCount looks at the complete type slice while decodeImage
						// only reads ColumnCount fields. These trailing types preserve the bitmap.
						table.ColumnType = append(table.ColumnType, mysql.MYSQL_TYPE_JSON)
					}
				}
				copyEvent.Table = &table
				if err = copyEvent.DecodeData(pos, raw); err != nil || len(copyEvent.Rows) != len(event.Rows) {
					return errPartialJSON
				}
				blobs = &copyEvent
			}
			before, ok := event.Rows[i-1][col].(string)
			diff, rawOK := blobs.Rows[i][col].([]byte)
			if !ok || !rawOK {
				return errPartialJSON
			}
			event.Rows[i][col], err = patchJSON(before, diff, func(value []byte) (string, error) { return decodeJSONValue(event, value) })
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// Reuse the configured JSONB decoder with a one-column full before image
// and a NULL after image. This retains the MySQL decimal rendering settings.
func decodeJSONValue(template *replication.RowsEvent, value []byte) (string, error) {
	e := *template
	e.Table = &replication.TableMapEvent{ColumnCount: 1, ColumnType: []byte{mysql.MYSQL_TYPE_JSON}, ColumnMeta: []uint16{4}}
	e.ColumnCount = 1
	e.ColumnBitmap1 = []byte{1}
	e.ColumnBitmap2 = []byte{1}
	buf := binary.LittleEndian.AppendUint32([]byte{0}, uint32(len(value)))
	buf = append(buf, value...)
	buf = append(buf, 0, 1)
	if err := e.DecodeData(0, buf); err != nil || len(e.Rows) != 2 {
		return "", errPartialJSON
	}
	text, ok := e.Rows[0][0].(string)
	if !ok {
		return "", errPartialJSON
	}
	return text, nil
}

func parseDocument(text string) (any, error) {
	if !utf8.ValidString(text) || !json.Valid([]byte(text)) {
		return nil, errPartialJSON
	}
	d := json.NewDecoder(strings.NewReader(text))
	d.UseNumber()
	var value any
	if err := d.Decode(&value); err != nil {
		return nil, errPartialJSON
	}
	return value, nil
}

func patchJSON(before string, vector []byte, decode func([]byte) (string, error)) (result string, err error) {
	defer func() {
		if recover() != nil {
			result, err = "", errPartialJSON
		}
	}()
	root, err := parseDocument(before)
	if err != nil || len(vector) == 0 {
		return "", errPartialJSON
	}
	read := func() ([]byte, error) {
		data, null, n, err := mysql.LengthEncodedString(vector)
		if err != nil || null || len(data) == 0 || n <= 0 || n > len(vector) {
			return nil, errPartialJSON
		}
		vector = vector[n:]
		return data, nil
	}
	for len(vector) > 0 {
		op := replication.JsonDiffOperation(vector[0])
		vector = vector[1:]
		path, err := read()
		if err != nil || len(path) < 2 || path[0] != '$' || !utf8.Valid(path) || op > replication.JsonDiffOperationRemove {
			return "", errPartialJSON
		}
		var value any
		if op != replication.JsonDiffOperationRemove {
			binaryValue, err := read()
			if err != nil {
				return "", err
			}
			text, err := decode(binaryValue)
			if err != nil {
				return "", err
			}
			value, err = parseDocument(text)
			if err != nil {
				return "", err
			}
		}
		root, err = applyDiff(root, path[1:], op, value, 0)
		if err != nil {
			return "", err
		}
	}
	out, err := json.Marshal(root)
	if err != nil {
		return "", errPartialJSON
	}
	return string(out), nil
}

func applyDiff(node any, path []byte, op replication.JsonDiffOperation, value any, depth int) (any, error) {
	if len(path) == 0 || depth >= 100 {
		return nil, errPartialJSON
	}
	switch target := node.(type) {
	case map[string]any:
		if path[0] != '.' || len(path) == 1 {
			return nil, errPartialJSON
		}
		path = path[1:]
		var name string
		if path[0] == '"' {
			dec := json.NewDecoder(bytes.NewReader(path))
			if err := dec.Decode(&name); err != nil {
				return nil, errPartialJSON
			}
			path = path[dec.InputOffset():]
		} else {
			n := bytes.IndexAny(path, ".[")
			if n < 0 {
				n = len(path)
			}
			if n == 0 || bytes.ContainsAny(path[:n], " \t*]\\\"") {
				return nil, errPartialJSON
			}
			name, path = string(path[:n]), path[n:]
		}
		current, exists := target[name]
		if len(path) > 0 {
			child, err := applyDiff(current, path, op, value, depth+1)
			if err != nil {
				return nil, err
			}
			target[name] = child
		} else if exists == (op == replication.JsonDiffOperationInsert) {
			return nil, errPartialJSON
		} else if op == replication.JsonDiffOperationRemove {
			delete(target, name)
		} else {
			target[name] = value
		}
		return target, nil
	case []any:
		end := bytes.IndexByte(path, ']')
		if path[0] != '[' || end < 2 {
			return nil, errPartialJSON
		}
		index, err := strconv.ParseUint(string(path[1:end]), 10, 31)
		if err != nil || index > uint64(len(target)) {
			return nil, errPartialJSON
		}
		i := int(index)
		path = path[end+1:]
		if len(path) == 0 && op == replication.JsonDiffOperationInsert {
			return slices.Insert(target, i, value), nil
		}
		if i >= len(target) {
			return nil, errPartialJSON
		}
		if len(path) > 0 {
			target[i], err = applyDiff(target[i], path, op, value, depth+1)
			return target, err
		}
		if op == replication.JsonDiffOperationRemove {
			return slices.Delete(target, i, i+1), nil
		}
		target[i] = value
		return target, nil
	}
	return nil, errPartialJSON
}
