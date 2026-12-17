// Package script compiles and executes bounded Lua row processors in isolated VMs.
package script

// Codec supplies the caller's wire value semantics without exposing database
// handles to scripts. Its implementation belongs to the processor's owner;
// concurrent Process calls require a codec safe for concurrent use.
type Codec interface {
	Normalize(value any, columnType string) (any, error)
	IntegerBits(value any) (uint64, bool)
}
