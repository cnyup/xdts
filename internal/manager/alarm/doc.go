// Package alarm decides when the state of a pipeline is worth telling someone about, and tells them.
//
// It holds no state of its own. What a rule has said before is read from the events that the Manager
// keeps, so a Manager that takes over from another, or starts again, goes on from where the events
// are. The Manager runs the engine inside its state transaction and keeps what comes out, the events
// and the notifications, in the same transaction; the senders run outside it.
package alarm
