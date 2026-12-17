// Package v1alpha1 holds the gRPC service and the messages of the peer transport: what Managers
// and Nodes send each other over mutually authenticated TLS. The messages carry coordination
// requests and replies, delivery tickets with body chunks, signed report batches and pages of
// control journals. Their authentication, authorization and durability are the business of
// package internal/transport/p2p, which serves and calls this service.
package v1alpha1
