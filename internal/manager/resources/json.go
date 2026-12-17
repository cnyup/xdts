package resources

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// DecodeStrict rejects unknown fields and trailing JSON values.
func DecodeStrict(body []byte, value any) error {
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	d.UseNumber()
	if err := d.Decode(value); err != nil {
		return errors.New("invalid request fields")
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("request must contain one JSON value")
	}
	return nil
}
