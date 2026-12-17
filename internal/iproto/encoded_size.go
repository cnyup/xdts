package iproto

import (
	"encoding/json"
	"errors"
)

// ErrNotEncodable says that a value cannot be encoded as JSON, text that is not valid
// UTF-8 among others. It carries nothing of the value.
var ErrNotEncodable = errors.New("value cannot be encoded as json")

// jsonSizer is a value that can tell how many bytes json.Marshal gives for it without making them.
// ok is true only for an exact count of a value that json.Marshal encodes without error.
type jsonSizer interface {
	JSONSize() (size int, ok bool)
}

// EncodedJSONSize uses an exact size calculation when available and falls back to JSON
// encoding. Encoding failures must propagate so invalid payloads cannot bypass size limits.
func EncodedJSONSize(value any) (int, error) {
	if sized, ok := value.(jsonSizer); ok {
		if size, known := sized.JSONSize(); known {
			return size, nil
		}
	}
	body, err := json.Marshal(value)
	if err != nil {
		return 0, ErrNotEncodable
	}
	return len(body), nil
}
