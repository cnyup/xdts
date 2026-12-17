// Command deepcopy runs Kubernetes deepcopy-gen for owned runtime and SQL records.
package main

import (
	"os"
	"path/filepath"

	"k8s.io/code-generator/cmd/deepcopy-gen/args"
	"k8s.io/code-generator/cmd/deepcopy-gen/generators"
	"k8s.io/gengo/v2"
	"k8s.io/gengo/v2/generator"
	"k8s.io/gengo/v2/types"
)

func main() {
	if err := os.Chdir(filepath.Join("..", "..", "..")); err != nil {
		panic(err)
	}
	options := args.New()
	options.OutputFile = "generated.dc.go"
	targets := func(context *generator.Context) []generator.Target {
		// time.Time is an immutable value. Its private Location pointer must be
		// shared as the standard library intends, rather than traversed or copied.
		// Treat its representation as opaque while generating ordinary records.
		context.Universe.Type(types.Name{Package: "time", Name: "Time"}).Members = nil
		return generators.GetTargets(context, options)
	}
	if err := gengo.Execute(generators.NameSystems(), generators.DefaultNameSystem(), targets, gengo.StdBuildTag, []string{
		"./internal/manager/state",
		"./internal/manager/repository/mysql",
		"./internal/node",
		"./internal/node/journal",
	}); err != nil {
		panic(err)
	}
}
