package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strconv"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// StatusError carries the server's typed failure and the HTTP response code.
type StatusError struct {
	Status         *metav1.Status
	HTTPStatusCode int
}

// Error returns the server's public message, without its raw response body.
func (e *StatusError) Error() string {
	if message := e.Status.GetMessage(); message != "" {
		return message
	}
	return "API request failed"
}

// Result owns the response bytes from one request. It can be decoded repeatedly
// into independently owned destinations.
type Result struct {
	revision   string
	body       []byte
	kind       string
	statusCode int
	err        error
}

func (r Result) checkResponse() Result {
	var metadata metav1.KindMeta
	if json.Unmarshal(r.body, &metadata) != nil || metadata.Kind == "" || metadata.ApiVersion == "" {
		r.err = errors.New("invalid API response metadata")
		return r
	}
	r.kind = metadata.Kind
	if metadata.Kind == "Status" && metadata.ApiVersion == "v1" {
		var status metav1.Status
		if json.Unmarshal(r.body, &status) != nil {
			r.err = errors.New("invalid API status response")
			return r
		}
		if status.Status != "Success" && status.Status != "Failure" {
			r.err = errors.New("invalid API status response")
			return r
		}
		if r.statusCode < http.StatusOK || r.statusCode >= http.StatusMultipleChoices || status.Status == "Failure" {
			r.err = &StatusError{Status: &status, HTTPStatusCode: r.statusCode}
		}
		return r
	}
	if metadata.ApiVersion != apiv1alpha1.APIVersion {
		r.err = errors.New("unsupported API response version")
		return r
	}
	if r.statusCode < http.StatusOK || r.statusCode >= http.StatusMultipleChoices {
		r.err = errors.New("API request failed without a status response")
	}
	return r
}

// Into decodes a successful response into the caller-owned value.
func (r Result) Into(value any) error {
	if r.err != nil {
		return r.err
	}
	if value != nil {
		destination := reflect.TypeOf(value)
		if destination.Kind() == reflect.Pointer {
			destination = destination.Elem()
			if destination.PkgPath() == reflect.TypeFor[apiv1alpha1.Node]().PkgPath() && destination.Name() != r.kind || destination == reflect.TypeFor[metav1.Status]() && r.kind != "Status" {
				return errors.New("API response kind does not match destination")
			}
		}
	}
	if value == nil || json.Unmarshal(r.body, value) != nil {
		return errors.New("decode API response failed")
	}
	return nil
}

// Error returns the request's construction, transport or server failure.
func (r Result) Error() error { return r.err }

// StatusCode returns the HTTP response code, or zero when no response arrived.
func (r Result) StatusCode() int { return r.statusCode }

// Raw returns a copy of the response bytes and the request's error.
func (r Result) Raw() ([]byte, error) { return append([]byte(nil), r.body...), r.err }

// Revision returns the configuration version captured by the server during
// this read. Zero is a valid revision. The bool distinguishes it from absence.
func (r Result) Revision() (uint64, bool) {
	if r.err != nil {
		return 0, false
	}
	revision, err := strconv.ParseUint(r.revision, 10, 64)
	if err != nil {
		return 0, false
	}
	return revision, true
}
