// Package guard pins a market-data adapter's HTTP requests to one host and a
// closed set of paths. Several brokers serve orders and accounts on the same
// host as their charts, so the request is checked again after it is built
// and immediately before it is sent, and redirects are never followed: a 3xx
// is the one way an already checked request could reach another path.
package guard

import (
	"errors"
	"net/http"
	"net/url"
	"time"
)

// ErrRefused reports a request outside the pinned host and paths, or a
// redirect answer. It never carries the URL, which may hold a symbol query.
var ErrRefused = errors.New("guard: request is outside the pinned host and paths")

// Target is one pinned destination. Host is URL.Host, with the port when the
// broker uses a non-default one. Methods maps each allowed path to its one
// allowed method.
type Target struct {
	Host    string
	Methods map[string]string
	// AllowQuery permits a query string (GET quotations); otherwise any
	// query is refused.
	AllowQuery bool
}

// Check refuses everything but https to the exact host, an allowed path with
// its method, no user info and no fragment.
func (t Target) Check(method string, u *url.URL) error {
	if u == nil || u.Scheme != "https" || u.Host != t.Host || u.User != nil || u.Fragment != "" || u.Opaque != "" {
		return ErrRefused
	}
	if u.RawQuery != "" && !t.AllowQuery {
		return ErrRefused
	}
	want, ok := t.Methods[u.Path]
	if !ok || want != method || u.RawPath != "" {
		return ErrRefused
	}
	return nil
}

// Client returns a copy of base (or a new client) that never follows a
// redirect and has a timeout.
func Client(base *http.Client, timeout time.Duration) *http.Client {
	client := &http.Client{Timeout: timeout}
	if base != nil {
		copied := *base
		client = &copied
		if client.Timeout <= 0 {
			client.Timeout = timeout
		}
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return client
}

// Do checks the built request against target, sends it with a client that
// follows no redirect, and refuses a 3xx answer.
func Do(client *http.Client, request *http.Request, target Target) (*http.Response, error) {
	if err := target.Check(request.Method, request.URL); err != nil {
		return nil, err
	}
	response, err := Client(client, 10*time.Second).Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		response.Body.Close()
		return nil, ErrRefused
	}
	return response, nil
}
