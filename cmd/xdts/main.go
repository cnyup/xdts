// Command xdts runs a manager, synchronization node or relay.
package main

import (
	"os"

	"xdts.io/mysql/cmd/xdts/app"
)

func main() {
	os.Exit(app.New().Run())
}
