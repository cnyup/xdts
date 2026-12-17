// Package engine selects, extracts, transforms and loads pipeline data.
// Each Engine belongs to one worker and owns its configuration, processors and
// database connections. Mutable engine state stays in that worker's context.
package engine
