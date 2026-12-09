package option

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Redirects must keep Range (itch#965) and drop Referer (itch#1960), and
// must not carry credentials to another host.
func TestRedirectPolicy(t *testing.T) {
	var got http.Header
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
	}))
	defer target.Close()
	// a different hostname than the origin
	targetURL := strings.Replace(target.URL, "127.0.0.1", "localhost", 1)

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetURL+"/file", http.StatusFound)
	}))
	defer origin.Close()

	c := &http.Client{}
	setupHTTPClient(c)

	req, err := http.NewRequest(http.MethodGet, origin.URL, nil)
	require.NoError(t, err)
	req.Header.Set("Range", "bytes=10-")
	req.Header.Set("Authorization", "secret")
	req.Header.Set("Cookie", "session=1")
	req.Header.Set("Referer", "https://example.com")

	res, err := c.Do(req)
	require.NoError(t, err)
	res.Body.Close()

	require.NotNil(t, got)
	assert.Equal(t, "bytes=10-", got.Get("Range"))
	assert.Empty(t, got.Get("Authorization"))
	assert.Empty(t, got.Get("Cookie"))
	assert.Empty(t, got.Get("Referer"))
}
