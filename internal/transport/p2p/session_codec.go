package p2p

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"

	transportv1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// sessionCodec bounds encoded session messages before protobuf unmarshalling.
// gRPC still receives the wire buffer under the shared server message limit;
// stream admission bounds the number of concurrent session receive buffers.
// Other business RPC message types retain the existing protobuf codec behavior.
type sessionCodec struct{ encoding.CodecV2 }

// Unmarshal decodes a session frame or delegates to the protobuf codec.
func (c sessionCodec) Unmarshal(data mem.BufferSlice, value any) error {
	limit := 0
	switch value.(type) {
	case *transportv1.SessionFrame:
		limit = sessionFrameLimit
	case *transportv1.SessionLaneFrame:
		limit = sessionLaneFrameLimit
	}
	if limit != 0 && data.Len() > limit {
		return status.Error(codes.ResourceExhausted, "session frame exceeds decode budget")
	}
	return c.CodecV2.Unmarshal(data, value)
}
