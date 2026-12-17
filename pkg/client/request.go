package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"xdts.io/mysql/proto/api/v1alpha1"
)

// Request is an immutable request description. Every setter returns a new
// description, allowing a base request to be reused by concurrent callers.
type Request struct {
	client   *Client
	resource string
	name     string
	action   string
	params   url.Values
	headers  http.Header
	body     []byte
	timeout  time.Duration
	err      error
}

func (r *Request) clone() *Request {
	cloned := *r
	cloned.params = make(url.Values, len(r.params))
	for key, values := range r.params {
		cloned.params[key] = append([]string(nil), values...)
	}
	cloned.headers = r.headers.Clone()
	cloned.body = append([]byte(nil), r.body...)
	return &cloned
}

// Resource selects a collection using one lower-case path segment.
func (r *Request) Resource(resource string) *Request {
	cloned := r.clone()
	if cloned.err != nil {
		return cloned
	}
	if cloned.resource != "" || !validSegment(resource, false) {
		cloned.err = errors.New("invalid or repeated API resource")
		return cloned
	}
	cloned.resource = resource
	return cloned
}

// Name selects an existing object by its identifier.
func (r *Request) Name(name string) *Request {
	cloned := r.clone()
	if cloned.err != nil {
		return cloned
	}
	if cloned.name != "" || !validSegment(name, true) {
		cloned.err = errors.New("invalid or repeated API object name")
		return cloned
	}
	cloned.name = name
	return cloned
}

// Action selects the operation, such as list, get, create, update or delete.
func (r *Request) Action(action string) *Request {
	cloned := r.clone()
	if cloned.err != nil {
		return cloned
	}
	if cloned.action != "" || !validSegment(action, false) {
		cloned.err = errors.New("invalid or repeated API action")
		return cloned
	}
	cloned.action = action
	return cloned
}

// Param appends an independently owned query parameter.
func (r *Request) Param(name, value string) *Request {
	cloned := r.clone()
	if cloned.err != nil {
		return cloned
	}
	if !validSegment(name, true) {
		cloned.err = errors.New("invalid API parameter name")
		return cloned
	}
	cloned.params.Add(name, value)
	return cloned
}

// Header replaces a request header without changing other request descriptions.
// Protocol and request-protection headers are set by Do.
func (r *Request) Header(name, value string) *Request {
	cloned := r.clone()
	if cloned.err != nil {
		return cloned
	}
	if !validHeaderName(name) || strings.ContainsAny(value, "\r\n") {
		cloned.err = errors.New("invalid API request header")
		return cloned
	}
	cloned.headers.Set(name, value)
	return cloned
}

// WithRevision requires the configuration revision observed when editing began.
func (r *Request) WithRevision(version uint64) *Request {
	return r.Header("X-XDTS-Revision", strconv.FormatUint(version, 10))
}

// Body immediately JSON-encodes value, retaining no mutable reference to it.
func (r *Request) Body(value any) *Request {
	cloned := r.clone()
	if cloned.err != nil {
		return cloned
	}
	body, err := json.Marshal(value)
	if err != nil {
		cloned.err = errors.New("encode API request body failed")
		return cloned
	}
	cloned.body = body
	return cloned
}

// Timeout bounds the entire request; a shorter caller deadline takes precedence.
func (r *Request) Timeout(timeout time.Duration) *Request {
	cloned := r.clone()
	if cloned.err != nil {
		return cloned
	}
	if timeout <= 0 {
		cloned.err = errors.New("API request timeout must be positive")
		return cloned
	}
	cloned.timeout = timeout
	return cloned
}

// Error returns any error encountered while describing the request.
func (r *Request) Error() error { return r.err }

// Do sends one POST request without automatic retries. Neither request bodies
// nor credentials are written to logs or included in transport error messages.
func (r *Request) Do(ctx context.Context) Result {
	if r.err != nil {
		return Result{err: r.err}
	}
	if r.resource == "" || r.action == "" && !isAuthenticationResource(r.resource) {
		return Result{err: errors.New("API resource and action are required")}
	}
	if isAuthenticationResource(r.resource) && (r.name != "" || r.action != "") {
		return Result{err: errors.New("authentication requests do not use names or actions")}
	}
	if ctx == nil {
		return Result{err: errors.New("API request context is required")}
	}
	if err := ctx.Err(); err != nil {
		return Result{err: err}
	}
	bounded, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	address := r.client.baseURL
	address.Path += v1alpha1.APIPath + "/" + r.resource
	if r.name != "" {
		address.Path += "/" + r.name
	}
	if r.action != "" {
		address.Path += "/" + r.action
	}
	address.RawQuery = r.params.Encode()
	req, err := http.NewRequestWithContext(bounded, http.MethodPost, address.String(), bytes.NewReader(r.body))
	if err != nil {
		return Result{err: errors.New("construct API request failed")}
	}
	req.Header = r.headers.Clone()
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-XDTS-Request", "1")
	response, err := r.client.httpClient.Do(req)
	if err != nil {
		if bounded.Err() != nil {
			return Result{err: bounded.Err()}
		}
		if errors.Is(err, context.Canceled) {
			return Result{err: context.Canceled}
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return Result{err: context.DeadlineExceeded}
		}
		return Result{err: errors.New("API transport failed")}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, r.client.responseLimit+1))
	result := Result{body: body, statusCode: response.StatusCode, revision: response.Header.Get("X-XDTS-Revision")}
	if err != nil {
		if bounded.Err() != nil {
			result.err = bounded.Err()
		} else if errors.Is(err, context.Canceled) {
			result.err = context.Canceled
		} else if errors.Is(err, context.DeadlineExceeded) {
			result.err = context.DeadlineExceeded
		} else {
			result.err = errors.New("read API response failed")
		}
		return result
	}
	if int64(len(body)) > r.client.responseLimit {
		return Result{statusCode: response.StatusCode, err: errors.New("API response exceeds configured limit")}
	}
	return result.checkResponse()
}

func validSegment(value string, identifier bool) bool {
	if len(value) == 0 || len(value) > 80 {
		return false
	}
	for i := range len(value) {
		c := value[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || identifier && (c >= 'A' && c <= 'Z' || c == '_') {
			continue
		}
		return false
	}
	return true
}

func isAuthenticationResource(resource string) bool {
	return resource == "login" || resource == "session" || resource == "logout"
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
			continue
		}
		return false
	}
	return true
}
