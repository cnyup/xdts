// Package client builds independent requests to the versioned XDTS HTTP API.
package client

import (
	"errors"
	"math"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"time"

	"xdts.io/mysql/proto/api/v1alpha1"
)

const (
	defaultTimeout       = 20 * time.Second
	defaultResponseLimit = int64(64 << 20)
)

// Config defines the server and bounds for a client. HTTPClient is copied;
// its transport and existing cookie jar may be shared by concurrent clients.
type Config struct {
	BaseURL          string
	HTTPClient       *http.Client
	Timeout          time.Duration
	MaxResponseBytes int64
}

// Client owns immutable request defaults and a concurrency-safe HTTP client.
type Client struct {
	baseURL       url.URL
	httpClient    *http.Client
	timeout       time.Duration
	responseLimit int64
}

// Post begins an independent request. API operations are selected by Action.
func (c *Client) Post() *Request {
	return &Request{client: c, timeout: c.timeout, params: make(url.Values), headers: make(http.Header)}
}

// APIVersion returns the schema version used by this client.
func (c *Client) APIVersion() string { return v1alpha1.APIVersion }

// New validates configuration and creates a client without contacting the server.
// A supplied cookie jar is retained; otherwise the client's copy receives one.
func New(cfg Config) (*Client, error) {
	base, err := url.Parse(cfg.BaseURL)
	if err != nil || base.Host == "" || base.Hostname() == "" || base.Opaque != "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" || (base.Scheme != "http" && base.Scheme != "https") {
		return nil, errors.New("invalid API base URL")
	}
	if cfg.Timeout < 0 || cfg.MaxResponseBytes < 0 || cfg.MaxResponseBytes == math.MaxInt64 {
		return nil, errors.New("invalid API client bounds")
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = defaultTimeout
	}
	if cfg.MaxResponseBytes == 0 {
		cfg.MaxResponseBytes = defaultResponseLimit
	}
	var httpClient http.Client
	if cfg.HTTPClient != nil {
		httpClient = *cfg.HTTPClient
	}
	if httpClient.Jar == nil {
		httpClient.Jar, err = cookiejar.New(nil)
		if err != nil {
			return nil, errors.New("initialize API cookie jar failed")
		}
	}
	// Redirects can change POST into GET or repeat a write at another endpoint.
	// Keep each Do limited to its explicitly selected API operation.
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	base.Path = strings.TrimRight(base.Path, "/")
	base.RawPath = ""
	return &Client{baseURL: *base, httpClient: &httpClient, timeout: cfg.Timeout, responseLimit: cfg.MaxResponseBytes}, nil
}
