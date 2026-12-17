package script

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strconv"

	lua "github.com/yuin/gopher-lua"
	luar "layeh.com/gopher-luar"

	rowmeta "xdts.io/mysql/internal/engine/row"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// No exported fields or dependency handles are available to luar. The explicit
// method set is the entire script interface; LState is used only by its bridge.
type rowView struct {
	codec   Codec
	row     *datav1alpha1.RowEvent
	failure error
}

func (r *rowView) failOperation(L *luar.LState, reason string) int {
	if r.failure == nil {
		r.failure = errors.New(reason)
	}
	L.RaiseError("invalid row operation")
	return 0
}
func (r *rowView) activeValues() map[string]*valuev1alpha1.SQLValue {
	if r.row.Kind == "delete" {
		return r.row.Before
	}
	return r.row.After
}
func (r *rowView) pushColumnValue(L *luar.LState, name string, value any) int {
	if typed, ok := value.(*valuev1alpha1.SQLValue); ok {
		if typed == nil {
			value = nil
		} else {
			var err error
			value, err = typed.Native()
			if err != nil {
				return r.failOperation(L, "invalid sql input")
			}
		}
	}

	if value == nil {
		L.Push(lua.LNil)
		return 1
	}
	kind := r.row.ColumnKinds[name]
	if kind == "binary" {
		decoded, err := r.codec.Normalize(value, kind)
		if err != nil {
			return r.failOperation(L, "lua binary input cannot be decoded")
		}
		binary, ok := decoded.([]byte)
		if !ok {
			return r.failOperation(L, "lua binary input has an invalid type")
		}
		L.Push(lua.LString(string(binary)))
		return 1
	}
	switch typed := value.(type) {
	case string:
		L.Push(lua.LString(typed))
	case []byte:
		L.Push(lua.LString(string(typed)))
	case json.Number:
		L.Push(lua.LString(typed.String()))
	case bool:
		L.Push(lua.LBool(typed))
	case float32:
		if math.IsNaN(float64(typed)) || math.IsInf(float64(typed), 0) {
			return r.failOperation(L, "lua numeric input must be finite")
		}
		L.Push(lua.LString(strconv.FormatFloat(float64(typed), 'g', -1, 32)))
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return r.failOperation(L, "lua numeric input must be finite")
		}
		L.Push(lua.LString(strconv.FormatFloat(typed, 'g', -1, 64)))
	default:
		value := reflect.ValueOf(value)
		switch value.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			L.Push(lua.LString(strconv.FormatInt(value.Int(), 10)))
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			L.Push(lua.LString(strconv.FormatUint(value.Uint(), 10)))
		default:
			return r.failOperation(L, "lua column input must be a scalar sql value")
		}
	}
	return 1
}

// Get returns a column from the active row image to the Lua caller.
func (r *rowView) Get(L *luar.LState) int {
	name := L.CheckString(1)
	return r.pushColumnValue(L, name, r.activeValues()[name])
}

// Before returns a column from the before image to the Lua caller.
func (r *rowView) Before(L *luar.LState) int {
	name := L.CheckString(1)
	return r.pushColumnValue(L, name, r.row.Before[name])
}

// Kind returns the event type to the Lua caller.
func (r *rowView) Kind(L *luar.LState) int {
	L.Push(lua.LString(r.row.Kind))
	return 1
}

// ColumnKind returns the transport value type of a column to the Lua caller.
func (r *rowView) ColumnKind(L *luar.LState) int {
	L.Push(lua.LString(r.row.ColumnKinds[L.CheckString(1)]))
	return 1
}

// Columns returns the ordered column names to the Lua caller.
func (r *rowView) Columns(L *luar.LState) int {
	names := L.NewTable()
	for _, name := range r.row.Columns {
		names.Append(lua.LString(name))
	}
	L.Push(names)
	return 1
}

// Set validates and updates a non-key column in the active row image.
func (r *rowView) Set(L *luar.LState) int {
	if L.GetTop() != 2 && L.GetTop() != 3 {
		return r.failOperation(L, "lua set requires a column, value and optional column type")
	}
	name := L.CheckString(1)
	if !metav1.ValidIdentifier(name) {
		return r.failOperation(L, "lua column name is invalid")
	}
	if rowmeta.ContainsColumn(r.row.Keys, name) {
		return r.failOperation(L, "lua processor cannot override a primary key")
	}
	if !rowmeta.ContainsColumn(r.row.Columns, name) && len(r.row.Columns) >= libraryItems {
		return r.failOperation(L, "lua column count exceeds supported bounds")
	}
	kind := r.row.ColumnKinds[name]
	if L.GetTop() > 2 {
		kind = L.CheckString(3)
	}
	if kind == "" {
		kind = "string"
	}
	switch kind {
	case "string", "binary", "number", "bit", "year", "enum", "set":
	default:
		return r.failOperation(L, "lua column type is invalid")
	}
	var value any
	switch typed := L.Get(2).(type) {
	case *lua.LNilType:
	case lua.LString:
		if len(typed) > datav1alpha1.MaxBatchSize {
			return r.failOperation(L, "lua column value exceeds transport limit")
		}
		value = string(typed)
	case lua.LBool:
		value = bool(typed)
	case lua.LNumber:
		return r.failOperation(L, "lua numeric writes require an exact decimal string")
	default:
		return r.failOperation(L, "lua column output must be a scalar sql value")
	}
	if value != nil {
		text, textValue := value.(string)
		if kind == "number" || kind == "bit" || kind == "year" {
			if boolean, ok := value.(bool); ok {
				text, textValue = "0", true
				if boolean {
					text = "1"
				}
			}
			if !textValue {
				return r.failOperation(L, "lua numeric writes require an exact decimal string")
			}
			switch kind {
			case "number":
				if _, err := luaDecimal(text); err != nil {
					return r.failOperation(L, "lua numeric output is invalid or exceeds precision bounds")
				}
				value = json.Number(text)
			case "bit":
				var err error
				value, err = r.codec.Normalize(text, "bit")
				if err != nil {
					return r.failOperation(L, "lua bit output must be an unsigned 64 bit integer")
				}
			case "year":
				var err error
				value, err = r.codec.Normalize(text, "year")
				if err != nil {
					return r.failOperation(L, "lua year output is outside supported bounds")
				}
			}
		} else if kind == "binary" {
			if !textValue {
				return r.failOperation(L, "lua binary output must be a byte string")
			}
			value = []byte(text)
		} else if kind == "set" && textValue {
			// Empty SET members use a numeric mask on the wire. Preserve that
			// representation on get/set roundtrips rather than binding a label.
			oldValue := r.activeValues()[name]
			var old any
			if oldValue != nil {
				var err error
				old, err = oldValue.Native()
				if err != nil {
					return r.failOperation(L, "invalid sql input")
				}
			}
			if _, number := old.(json.Number); number {
				var err error
				value, err = r.codec.Normalize(text, "bit")
				if err != nil {
					return r.failOperation(L, "lua set membership output is invalid")
				}
			} else if _, number := r.codec.IntegerBits(old); number {
				var err error
				value, err = r.codec.Normalize(text, "bit")
				if err != nil {
					return r.failOperation(L, "lua set membership output is invalid")
				}
			}
		}
	}
	encoded, err := valuev1alpha1.NewSQLValue(value)
	if err != nil {
		return r.failOperation(L, "invalid sql output")
	}
	if r.row.ColumnKinds == nil {
		r.row.ColumnKinds = make(map[string]string)
	}
	if r.row.Kind == "delete" {
		if r.row.Before == nil {
			r.row.Before = make(map[string]*valuev1alpha1.SQLValue)
		}
		r.row.Before[name] = encoded
	} else {
		if r.row.After == nil {
			r.row.After = make(map[string]*valuev1alpha1.SQLValue)
		}
		r.row.After[name] = encoded
	}
	r.row.ColumnKinds[name] = kind
	if !rowmeta.ContainsColumn(r.row.Columns, name) {
		r.row.Columns = append(r.row.Columns, name)
	}
	if !rowmeta.ContainsColumn(r.row.UpdatedColumns, name) {
		r.row.UpdatedColumns = append(r.row.UpdatedColumns, name)
	}
	return 0
}

// Drop removes a non-key column from both row images and their metadata.
func (r *rowView) Drop(L *luar.LState) int {
	name := L.CheckString(1)
	if !metav1.ValidIdentifier(name) {
		return r.failOperation(L, "lua column name is invalid")
	}
	if rowmeta.ContainsColumn(r.row.Keys, name) {
		return r.failOperation(L, "lua processor cannot remove a primary key")
	}
	delete(r.row.Before, name)
	delete(r.row.After, name)
	delete(r.row.ColumnKinds, name)
	r.row.Columns = rowmeta.RemoveColumn(r.row.Columns, name)
	r.row.UpdatedColumns = rowmeta.RemoveColumn(r.row.UpdatedColumns, name)
	return 0
}
