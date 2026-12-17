package script

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"time"

	lua "github.com/yuin/gopher-lua"
	"github.com/yuin/gopher-lua/parse"
	luar "layeh.com/gopher-luar"

	"xdts.io/mysql/internal/iproto"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

const (
	defaultTimeout = 100 * time.Millisecond
	maxScriptBytes = 64 << 10
	maxTimeoutMS   = 5000
	libraryBytes   = 1 << 20
	libraryItems   = 4096
)

// Processor pools VMs. A fresh environment and private library tables isolate each call.
// gopher-lua has no safe hard heap quota in process: these are capability and
// work limits for administrator scripts, not hostile-code memory isolation.
type Processor struct {
	pool    sync.Pool
	codec   Codec
	proto   *lua.FunctionProto
	timeout time.Duration
}

// Process runs the script in a fresh sandbox over independently owned row values.
func (p *Processor) Process(ctx context.Context, row *datav1alpha1.RowEvent) (*datav1alpha1.RowEvent, bool, error) {
	if err := ctx.Err(); err != nil {
		return row, false, err
	}
	owned := row.DeepCopy()
	bounded, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	sandbox := p.acquire(bounded)
	reusable := false
	defer func() { p.release(sandbox, reusable && bounded.Err() == nil) }()
	state := sandbox.state
	configureRowAccess(state)
	view := &rowView{row: owned, codec: p.codec}
	scriptFailure := func() error {
		if bounded.Err() != nil {
			return errors.New("lua processor execution canceled or timed out")
		}
		if view.failure != nil {
			return view.failure
		}
		return errors.New("lua processor execution failed")
	}
	program := state.NewFunctionFromProto(p.proto)
	env := sandbox.environment()
	state.SetFEnv(program, env)
	if err := state.CallByParam(lua.P{Fn: program, NRet: 0, Protect: true}); err != nil {
		return row, false, scriptFailure()
	}
	arg := luar.New(state, view)
	schema := state.NewTable()
	schema.RawSetString("database", lua.LString(row.Schema))
	schema.RawSetString("table", lua.LString(row.Table))
	found := false
	for _, name := range []string{"process", "before_filter", "before_write"} {
		hook := env.RawGetString(name)
		if hook == lua.LNil {
			continue
		}
		fn, ok := hook.(*lua.LFunction)
		if !ok || fn.IsG {
			return row, false, errors.New("invalid lua row hook")
		}
		found = true
		args := []lua.LValue{arg}
		if name != "process" {
			args = append(args, schema)
		}
		if err := state.CallByParam(lua.P{Fn: fn, NRet: 1, Protect: true}, args...); err != nil || bounded.Err() != nil || view.failure != nil {
			return row, false, scriptFailure()
		}
		value := state.Get(-1)
		state.Pop(1)
		if name == "before_write" {
			if value != arg {
				return row, false, errors.New("before_write must return its row")
			}
		} else {
			keep, ok := value.(lua.LBool)
			if !ok {
				return row, false, errors.New("lua row filter must return a boolean")
			}
			if !bool(keep) {
				reusable = true
				return row, false, nil
			}
		}
	}
	if !found && env.RawGetString("conflict_resolver") == lua.LNil {
		return row, false, errors.New("lua script must define a row hook")
	}
	reusable = true
	size, err := iproto.EncodedJSONSize(view.row)
	if err != nil {
		return row, false, errors.New("lua processor row cannot be encoded as json")
	}
	if size > datav1alpha1.MaxBatchSize {
		return row, false, errors.New("lua processor row exceeds 128 mib json limit")
	}
	return view.row, true, nil
}

// Resolve evaluates a conflict against a locked destination row. Only a
// custom result may use changes to the private copy of the source row.
func (p *Processor) Resolve(ctx context.Context, src, dst *datav1alpha1.RowEvent) (string, *datav1alpha1.RowEvent, error) {
	bounded, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	s := p.acquire(bounded)
	reusable := false
	defer func() { p.release(s, reusable && bounded.Err() == nil) }()
	L := s.state
	configureRowAccess(L)
	env := s.environment()
	program := L.NewFunctionFromProto(p.proto)
	L.SetFEnv(program, env)
	invalid := errors.New("CONFLICT_UNRESOLVED: conflict_resolver failed or returned an invalid action")
	if err := L.CallByParam(lua.P{Fn: program, Protect: true}); err != nil {
		return "", nil, invalid
	}
	fn, ok := env.RawGetString("conflict_resolver").(*lua.LFunction)
	if !ok || fn.IsG {
		return "", nil, invalid
	}
	a, b := &rowView{row: src.DeepCopy(), codec: p.codec}, &rowView{row: dst.DeepCopy(), codec: p.codec}
	schema := L.NewTable()
	schema.RawSetString("database", lua.LString(src.Schema))
	schema.RawSetString("table", lua.LString(src.Table))
	if err := L.CallByParam(lua.P{Fn: fn, NRet: 1, Protect: true}, luar.New(L, a), luar.New(L, b), schema); err != nil || bounded.Err() != nil || a.failure != nil || b.failure != nil {
		return "", nil, invalid
	}
	action, ok := L.Get(-1).(lua.LString)
	if !ok {
		return "", nil, invalid
	}
	reusable = true
	switch action {
	case "ignore", "error", "overwrite":
		return string(action), src, nil
	case "custom":
		return "custom", a.row, nil
	}
	return "", nil, invalid
}

// New validates and compiles a Lua processor with explicitly supplied value semantics.
func New(config *corev1alpha1.Script, codec Codec) (*Processor, error) {
	if codec == nil {
		return nil, errors.New("lua value codec is required")
	}
	if config == nil || len(config.Script) == 0 || len(config.Script) > maxScriptBytes {
		return nil, errors.New("lua script must contain between 1 and 65536 bytes")
	}
	if config.TimeoutMs < 0 || config.TimeoutMs > maxTimeoutMS {
		return nil, errors.New("lua timeout must be between 1 and 5000 milliseconds or zero for default")
	}
	chunk, err := parse.Parse(strings.NewReader(config.Script), "processor.lua")
	if err != nil {
		// Parser errors can contain source text. Never propagate the script,
		// constants or an underlying Lua error into manager/node diagnostics.
		return nil, errors.New("lua processor syntax is invalid")
	}
	proto, err := lua.Compile(chunk, "processor.lua")
	if err != nil {
		return nil, errors.New("lua processor cannot be compiled")
	}
	timeout := defaultTimeout
	if config.TimeoutMs > 0 {
		timeout = time.Duration(config.TimeoutMs) * time.Millisecond
	}
	return &Processor{proto: proto, timeout: timeout, codec: codec}, nil
}

func configureRowAccess(state *lua.LState) {
	config := luar.GetConfig(state)
	config.FieldNames = func(reflect.Type, reflect.StructField) []string { return nil }
	config.MethodNames = func(_ reflect.Type, method reflect.Method) []string {
		switch method.Name {
		case "Get", "Before", "Set", "Drop", "Kind", "Columns":
			return []string{strings.ToLower(method.Name)}
		case "ColumnKind":
			return []string{"column_kind"}
		default:
			return nil
		}
	}
}
