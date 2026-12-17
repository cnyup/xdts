// Package resource contains the compiled management console embedded in xdts.
package resource

import (
	"embed"
	"io/fs"
)

//go:embed web/index.html web/assets
var console embed.FS

// Assets returns the read-only console filesystem with index.html at its root.
func Assets() (fs.FS, error) {
	return fs.Sub(console, "web")
}
