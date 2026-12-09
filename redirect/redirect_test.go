package redirect_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/itchio/httpkit/redirect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientEnforcesRedirectLimitWithoutPolicy(t *testing.T) {
	var hops int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hops++
		http.Redirect(w, r, fmt.Sprintf("/%d", hops), http.StatusFound)
	}))
	defer server.Close()

	_, err := redirect.Client(server.Client()).Get(server.URL)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "stopped after 10 redirects")
	assert.Equal(t, redirect.MaxRedirects, hops, "same as net/http's default policy")
}

func TestClientRunsWrappedPolicy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/next", http.StatusFound)
	}))
	defer server.Close()

	c := server.Client()
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	res, err := redirect.Client(c).Get(server.URL)
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusFound, res.StatusCode)
}

func TestClientDoesNotModifyOriginal(t *testing.T) {
	c := &http.Client{}
	_ = redirect.Client(c)
	assert.Nil(t, c.CheckRedirect)
	assert.NotNil(t, redirect.Client(nil).CheckRedirect)
}

func TestPrepareStripsAddedAndChangedHeaders(t *testing.T) {
	var seen []http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Clone())
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/next", http.StatusFound)
		}
	}))
	defer server.Close()

	req, err := http.NewRequest("GET", server.URL, nil)
	require.NoError(t, err)
	req.Header.Set("X-Changed", "before")
	req.Header.Set("X-Kept", "same")

	req, err = redirect.Prepare(req, func(r *http.Request) error {
		r.Header.Set("X-Changed", "after")
		r.Header.Set("X-Added", "new")
		r.Header.Set("Authorization", "secret")
		return nil
	})
	require.NoError(t, err)

	res, err := redirect.Client(server.Client()).Do(req)
	require.NoError(t, err)
	res.Body.Close()

	require.Len(t, seen, 2)
	assert.Equal(t, "after", seen[0].Get("X-Changed"))
	assert.Equal(t, "secret", seen[0].Get("Authorization"))
	for _, h := range []string{"X-Changed", "X-Added", "Authorization", "Referer"} {
		assert.Empty(t, seen[1].Get(h), h)
	}
	assert.Equal(t, "same", seen[1].Get("X-Kept"))
}

func TestPrepareError(t *testing.T) {
	req, _ := http.NewRequest("GET", "http://example.invalid", nil)
	_, err := redirect.Prepare(req, func(*http.Request) error { return fmt.Errorf("nope") })
	assert.Error(t, err)
}

// Prepare composes: headers recorded by an earlier call are still stripped
// after a second call.
func TestPrepareComposes(t *testing.T) {
	var seen []http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Clone())
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/next", http.StatusFound)
		}
	}))
	defer server.Close()

	req, err := http.NewRequest("GET", server.URL, nil)
	require.NoError(t, err)
	req, err = redirect.Prepare(req, func(r *http.Request) error {
		r.Header.Set("X-First", "1")
		return nil
	})
	require.NoError(t, err)
	req, err = redirect.Prepare(req, func(r *http.Request) error {
		r.Header.Set("X-Second", "2")
		return nil
	})
	require.NoError(t, err)

	res, err := redirect.Client(server.Client()).Do(req)
	require.NoError(t, err)
	res.Body.Close()

	require.Len(t, seen, 2)
	assert.Equal(t, "1", seen[0].Get("X-First"))
	assert.Equal(t, "2", seen[0].Get("X-Second"))
	assert.Empty(t, seen[1].Get("X-First"))
	assert.Empty(t, seen[1].Get("X-Second"))
}
