package script

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"

	"github.com/shopspring/decimal"
	lua "github.com/yuin/gopher-lua"
)

// A sandbox is leased exclusively to one invocation at a time.
type sandbox struct{ state *lua.LState }

func (s *sandbox) close() { s.state.Close() }

func (s *sandbox) initializeLibraries() {
	L := s.state
	lua.OpenBase(L)
	lua.OpenString(L)
	lua.OpenTable(L)
	lua.OpenMath(L)
	L.SetTop(0)
	allowed := map[string]bool{"_G": true, "_VERSION": true, "assert": true, "error": true,
		"ipairs": true, "pairs": true, "next": true, "pcall": true, "xpcall": true,
		"rawequal": true, "rawget": true, "rawset": true, "select": true,
		"tonumber": true, "tostring": true, "type": true, "unpack": true,
		"string": true, "table": true, "math": true}
	globals := L.Get(lua.GlobalsIndex).(*lua.LTable)
	s.pruneTable(globals, allowed)
	stringLib := L.GetGlobal("string").(*lua.LTable)
	s.pruneTable(stringLib, map[string]bool{"byte": true, "char": true, "len": true,
		"lower": true, "upper": true, "sub": true, "reverse": true})
	// Lua strings are byte strings. Go's Unicode case conversion replaces
	// invalid UTF-8, so use Lua's ASCII conversion and retain every other byte.
	stringLib.RawSetString("lower", L.NewFunction(s.stringLower))
	stringLib.RawSetString("upper", L.NewFunction(s.stringUpper))
	s.wrapLibrary(stringLib)
	stringLib.RawSetString("concat", L.NewFunction(s.stringConcat))
	stringLib.RawSetString("rep", L.NewFunction(s.stringRep))
	tableLib := L.GetGlobal("table").(*lua.LTable)
	s.pruneTable(tableLib, map[string]bool{"getn": true, "maxn": true, "insert": true, "remove": true})
	s.wrapLibrary(tableLib)
	tableLib.RawSetString("concat", L.NewFunction(s.tableConcat))
	mathLib := L.GetGlobal("math").(*lua.LTable)
	mathLib.RawSetString("random", lua.LNil)
	mathLib.RawSetString("randomseed", lua.LNil)
	decimalLib := L.NewTable()
	for _, operation := range []string{"add", "sub", "mul", "compare"} {
		decimalLib.RawSetString(operation, L.NewFunction(func(state *lua.LState) int {
			leftText, leftString := state.Get(1).(lua.LString)
			rightText, rightString := state.Get(2).(lua.LString)
			if !leftString || !rightString || state.GetTop() != 2 {
				state.RaiseError("decimal operands must be exact decimal strings")
				return 0
			}
			left, err := luaDecimal(string(leftText))
			if err != nil {
				state.RaiseError("invalid bounded decimal operand")
				return 0
			}
			right, err := luaDecimal(string(rightText))
			if err != nil {
				state.RaiseError("invalid bounded decimal operand")
				return 0
			}
			var result decimal.Decimal
			switch operation {
			case "add":
				result = left.Add(right)
			case "sub":
				result = left.Sub(right)
			case "mul":
				result = left.Mul(right)
			case "compare":
				state.Push(lua.LNumber(left.Cmp(right)))
				return 1
			}
			if result.Exponent() < -324 || result.Exponent() > 308 {
				state.RaiseError("decimal result exceeds supported bounds")
				return 0
			}
			text := result.String()
			if _, err := luaDecimal(text); err != nil {
				state.RaiseError("decimal result exceeds supported bounds")
				return 0
			}
			state.Push(lua.LString(text))
			return 1
		}))
	}
	L.SetGlobal("decimal", decimalLib)
}

func (s *sandbox) stringLower(L *lua.LState) int { return s.stringCase(L, false) }
func (s *sandbox) stringUpper(L *lua.LState) int { return s.stringCase(L, true) }
func (s *sandbox) stringCase(L *lua.LState, upper bool) int {
	text := []byte(L.CheckString(1))
	for index, value := range text {
		if upper && value >= 'a' && value <= 'z' {
			text[index] = value - ('a' - 'A')
		} else if !upper && value >= 'A' && value <= 'Z' {
			text[index] = value + ('a' - 'A')
		}
	}
	L.Push(lua.LString(string(text)))
	return 1
}

func (s *sandbox) pruneTable(table *lua.LTable, allowed map[string]bool) {
	var remove []lua.LValue
	table.ForEach(func(key, _ lua.LValue) {
		if !allowed[key.String()] {
			remove = append(remove, key)
		}
	})
	for _, key := range remove {
		table.RawSet(key, lua.LNil)
	}
}
func (s *sandbox) wrapLibrary(table *lua.LTable) {
	table.ForEach(func(key, value lua.LValue) {
		function, ok := value.(*lua.LFunction)
		if !ok || !function.IsG {
			return
		}
		original := function.GFunction
		table.RawSet(key, s.state.NewFunction(func(state *lua.LState) int {
			if state.GetTop() > libraryItems {
				state.RaiseError("library argument count exceeds supported bounds")
				return 0
			}
			for index := 1; index <= state.GetTop(); index++ {
				switch value := state.Get(index).(type) {
				case lua.LString:
					if len(value) > libraryBytes {
						state.RaiseError("library string input exceeds supported bounds")
						return 0
					}
				case *lua.LTable:
					if value.Len() > libraryItems {
						state.RaiseError("library table input exceeds supported bounds")
						return 0
					}
				}
			}
			return original(state)
		}))
	})
}
func (s *sandbox) stringConcat(L *lua.LState) int {
	if L.GetTop() > libraryItems {
		L.RaiseError("concat argument count exceeds supported bounds")
		return 0
	}
	var output strings.Builder
	for i := 1; i <= L.GetTop(); i++ {
		text := L.CheckString(i)
		if len(text) > libraryBytes-output.Len() {
			L.RaiseError("concat output exceeds supported bounds")
			return 0
		}
		output.WriteString(text)
	}
	L.Push(lua.LString(output.String()))
	return 1
}
func (s *sandbox) stringRep(L *lua.LState) int {
	text := L.CheckString(1)
	count := float64(L.CheckNumber(2))
	if math.IsNaN(count) || math.IsInf(count, 0) || count < 0 || count != math.Trunc(count) || count > libraryBytes || len(text) > libraryBytes || count*float64(len(text)) > libraryBytes {
		L.RaiseError("rep output exceeds supported bounds")
		return 0
	}
	L.Push(lua.LString(strings.Repeat(text, int(count))))
	return 1
}
func (s *sandbox) tableConcat(L *lua.LState) int {
	table := L.CheckTable(1)
	separator := L.OptString(2, "")
	start, end := L.OptInt(3, 1), L.OptInt(4, table.Len())
	if len(separator) > libraryBytes || table.Len() > libraryItems || start < 1 || end > table.Len() || end-start > libraryItems {
		L.RaiseError("table concat input exceeds supported bounds")
		return 0
	}
	var output strings.Builder
	for index := start; index <= end; index++ {
		value, ok := table.RawGetInt(index).(lua.LString)
		if !ok {
			L.RaiseError("table concat requires byte strings")
			return 0
		}
		if index > start {
			if len(separator) > libraryBytes-output.Len() {
				L.RaiseError("table concat output exceeds supported bounds")
				return 0
			}
			output.WriteString(separator)
		}
		if len(value) > libraryBytes-output.Len() {
			L.RaiseError("table concat output exceeds supported bounds")
			return 0
		}
		output.WriteString(string(value))
	}
	L.Push(lua.LString(output.String()))
	return 1
}

func (p *Processor) acquire(ctx context.Context) *sandbox {
	if s, ok := p.pool.Get().(*sandbox); ok {
		s.state.SetContext(ctx)
		return s
	}
	return newSandbox(ctx)
}
func (p *Processor) release(s *sandbox, ok bool) {
	if !ok {
		s.close()
		return
	}
	s.state.SetTop(0)
	s.state.RemoveContext()
	p.pool.Put(s)
}

// Copy the allowlisted library tables so Lua assignments to _G, string,
// decimal and math cannot persist in the next execution.
func (s *sandbox) environment() *lua.LTable {
	L := s.state
	env := L.NewTable()
	L.Get(lua.GlobalsIndex).(*lua.LTable).ForEach(func(k, v lua.LValue) {
		if k == lua.LString("_G") {
			return
		}
		if library, ok := v.(*lua.LTable); ok {
			clone := L.NewTable()
			library.ForEach(func(key, value lua.LValue) { clone.RawSet(key, value) })
			v = clone
		}
		env.RawSet(k, v)
	})
	env.RawSetString("_G", env)
	return env
}

func newSandbox(ctx context.Context) *sandbox {
	sandbox := &sandbox{state: lua.NewState(lua.Options{SkipOpenLibs: true, CallStackSize: 64,
		RegistrySize: 256, RegistryMaxSize: 2048, RegistryGrowStep: 256})}
	sandbox.state.SetContext(ctx)
	sandbox.initializeLibraries()
	return sandbox
}

func luaDecimal(text string) (decimal.Decimal, error) {
	var zero decimal.Decimal
	if len(text) == 0 || len(text) > 1024 || !json.Valid([]byte(text)) {
		return zero, errors.New("invalid bounded decimal")
	}
	// NewFromString parses the coefficient and exponent without expanding
	// 10^exponent. Check the exponent before any arithmetic or String call.
	value, err := decimal.NewFromString(text)
	if err != nil || value.Exponent() < -324 || value.Exponent() > 308 {
		return zero, errors.New("invalid bounded decimal")
	}
	return value, nil
}
