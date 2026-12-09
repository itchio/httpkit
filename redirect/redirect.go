// Package redirect keeps credentials from following HTTP redirects.
//
// net/http copies a request's headers onto each redirect and keeps
// credentials when the target is the same host or one of its subdomains,
// even over plain http, on another port, or at a path the server chose.
// The client returned by Client strips credentials from every redirect.
package redirect

import (
	"context"
	"errors"
	"net/http"
	"reflect"
)

// MaxRedirects is the most redirects a Client follows when the wrapped
// client has no redirect policy of its own, matching net/http's default.
const MaxRedirects = 10

// alwaysStripped are removed from every redirect, whatever set them.
var alwaysStripped = []string{"Authorization", "Proxy-Authorization", "Referer"}

type preparedKeysKey struct{}

// Client returns a shallow copy of c (http.DefaultClient when c is nil)
// whose redirects run c's own redirect policy, then remove Authorization,
// Proxy-Authorization, Referer and any header recorded by Prepare.
func Client(c *http.Client) *http.Client {
	if c == nil {
		c = http.DefaultClient
	}
	inner := c.CheckRedirect
	wrapped := *c
	wrapped.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if inner != nil {
			if err := inner(req, via); err != nil {
				return err
			}
		} else if len(via) >= MaxRedirects {
			return errors.New("stopped after 10 redirects")
		}

		for _, key := range alwaysStripped {
			req.Header.Del(key)
		}
		if keys, ok := req.Context().Value(preparedKeysKey{}).([]string); ok {
			for _, key := range keys {
				delete(req.Header, key)
				req.Header.Del(key)
			}
		}
		return nil
	}
	return &wrapped
}

// Prepare runs prepare on req and returns req carrying a record of every
// header prepare added or changed, so a Client strips them from redirects.
// net/http gives redirect requests the original request's context, which is
// where the record lives.
func Prepare(req *http.Request, prepare func(*http.Request) error) (*http.Request, error) {
	before := req.Header.Clone()
	if before == nil {
		before = http.Header{}
	}
	if req.Header == nil {
		req.Header = http.Header{}
	}

	if err := prepare(req); err != nil {
		return nil, err
	}

	// keep what earlier Prepare calls recorded, so calls compose
	prior, _ := req.Context().Value(preparedKeysKey{}).([]string)
	keys := append([]string(nil), prior...)
	for key, values := range req.Header {
		if !reflect.DeepEqual(before[key], values) {
			keys = append(keys, key)
		}
	}
	if len(keys) == len(prior) {
		return req, nil
	}
	return req.WithContext(context.WithValue(req.Context(), preparedKeysKey{}, keys)), nil
}
