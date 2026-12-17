package resources

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"

	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// EmptyActionBody accepts only an empty body or an empty JSON object.
func EmptyActionBody(body []byte) error {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	if bytes.TrimSpace(body)[0] != '{' || DecodeStrict(body, &struct{}{}) != nil {
		return errors.New("action does not accept request fields")
	}
	return nil
}

// VersionedSuccess returns the standard success Status document.
func VersionedSuccess(code int) *runtimev1alpha1.Response {
	return Success(code, &metav1.Status{ApiVersion: "v1", Kind: "Status", Metadata: &metav1.ListMeta{}, Status: "Success", Code: int32(code)})
}

// VersionedFailure maps a domain failure to a standard Status document.
func VersionedFailure(response *runtimev1alpha1.Response) *runtimev1alpha1.Response {
	var body apiv1alpha1.ErrorResponse
	_ = json.Unmarshal(response.Body, &body)
	if body.Error == "" {
		body.Error = "request failed"
	}
	reason := "BadRequest"
	switch response.Status {
	case http.StatusUnauthorized:
		reason = "Unauthorized"
	case http.StatusForbidden:
		reason = "Forbidden"
	case http.StatusNotFound:
		reason = "NotFound"
	case http.StatusMethodNotAllowed:
		reason = "MethodNotAllowed"
	case http.StatusPreconditionRequired:
		reason = "PreconditionRequired"
	case http.StatusConflict:
		reason = "Conflict"
	case http.StatusUnprocessableEntity:
		reason = "Invalid"
	case http.StatusTooManyRequests:
		reason = "TooManyRequests"
	case http.StatusInternalServerError:
		reason = "InternalError"
	case http.StatusServiceUnavailable:
		reason = "ServiceUnavailable"
	}
	result := Success(int(response.Status), &metav1.Status{ApiVersion: "v1", Kind: "Status", Metadata: &metav1.ListMeta{}, Status: "Failure", Reason: reason, Message: body.Error, Code: int32(response.Status)})
	result.Error = response.Error
	return result
}

// Success encodes a response value once and rejects encoding failures.
func Success(status int, value any) *runtimev1alpha1.Response {
	body, err := json.Marshal(value)
	if err != nil {
		return Failure(500, "response encoding failed")
	}
	return &runtimev1alpha1.Response{Status: int32(status), Body: body}
}

// Failure creates a sanitized domain error response.
func Failure(status int, message string) *runtimev1alpha1.Response {
	b, _ := json.Marshal(&apiv1alpha1.ErrorResponse{Error: message})
	return &runtimev1alpha1.Response{Status: int32(status), Body: b, Error: message}
}
