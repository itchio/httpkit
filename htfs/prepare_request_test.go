package htfs_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itchio/httpkit/htfs"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An API endpoint that requires a header and redirects to storage on another
// host: the header must reach the API on every request, renewals included,
// and never reach storage.
func Test_PrepareRequestAuthorizesEveryRequestButNotRedirectTarget(t *testing.T) {
	fakeData := []byte("0123456789abcdef")

	var storageRequests, storageRejections atomic.Int32
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		storageRequests.Add(1)
		assert.Empty(t, r.Header.Get("Authorization"), "credentials leaked to storage host")
		if storageRequests.Load() == 1 {
			// first signed URL is "expired"
			storageRejections.Add(1)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		http.ServeContent(w, r, "file.bin", time.Time{}, strings.NewReader(string(fakeData)))
	}))
	defer storage.Close()
	// a different hostname than the API server, as in production
	storageURL := strings.Replace(storage.URL, "127.0.0.1", "localhost", 1)

	var apiRequests atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiRequests.Add(1)
		if r.Header.Get("Authorization") != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		http.Redirect(w, r, storageURL+"/file.bin", http.StatusFound)
	}))
	defer api.Close()

	res := htfs.Resource{
		GetURL: func(context.Context) (string, error) { return api.URL + "/download", nil },
		NeedsRenewal: func(res *http.Response, body []byte) bool {
			return res.StatusCode == http.StatusForbidden
		},
		PrepareRequest: func(req *http.Request) error {
			req.Header.Set("Authorization", "secret")
			return nil
		},
	}

	f, err := htfs.Open(context.Background(), res, defaultSettings(t))
	require.NoError(t, err)
	defer f.Close()

	data, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.Equal(t, fakeData, data)

	assert.EqualValues(t, 1, storageRejections.Load())
	assert.GreaterOrEqual(t, apiRequests.Load(), int32(2), "renewal should go back through the API")
}

func Test_PrepareRequestErrorFailsOpen(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
	}))
	defer server.Close()

	prepErr := errors.New("no credentials")
	_, err := htfs.Open(context.Background(), htfs.Resource{
		GetURL:         func(context.Context) (string, error) { return server.URL, nil },
		PrepareRequest: func(*http.Request) error { return prepErr },
	}, defaultSettings(t))
	assert.ErrorIs(t, err, prepErr)
	assert.EqualValues(t, 0, requests.Load())
}

func Test_OpenRequiresGetURL(t *testing.T) {
	_, err := htfs.Open(context.Background(), htfs.Resource{}, defaultSettings(t))
	assert.Error(t, err)
}

// The API redirects to its own host (another path), then to another host,
// then back to the API host: no hop after the first may carry credentials,
// headers PrepareRequest set, or a Referer. net/http alone would keep
// Authorization on the same-host hops.
func Test_PrepareRequestStrippedOnEveryRedirectHop(t *testing.T) {
	fakeData := []byte("0123456789abcdef")

	checkClean := func(r *http.Request) {
		for _, h := range []string{"Authorization", "X-Itch-Secret", "Referer", "Proxy-Authorization"} {
			assert.Empty(t, r.Header.Get(h), "%s leaked to %s%s", h, r.Host, r.URL.Path)
		}
	}

	var otherURL string
	var apiURL string
	var finalRequests atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/download":
			if r.Header.Get("Authorization") != "secret" || r.Header.Get("X-Itch-Secret") != "pw" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			http.Redirect(w, r, "/same-host-other-path?x=1", http.StatusFound)
		case "/same-host-other-path":
			checkClean(r)
			http.Redirect(w, r, otherURL+"/hop", http.StatusFound)
		case "/back-home":
			checkClean(r)
			finalRequests.Add(1)
			http.ServeContent(w, r, "file.bin", time.Time{}, strings.NewReader(string(fakeData)))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()
	apiURL = api.URL

	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkClean(r)
		http.Redirect(w, r, apiURL+"/back-home", http.StatusFound)
	}))
	defer other.Close()
	otherURL = strings.Replace(other.URL, "127.0.0.1", "localhost", 1)

	settings := defaultSettings(t)
	// a caller policy that tries to put the credentials back
	settings.Client = &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			req.Header.Set("Authorization", via[0].Header.Get("Authorization"))
			return nil
		},
	}

	f, err := htfs.Open(context.Background(), htfs.Resource{
		GetURL: func(context.Context) (string, error) { return api.URL + "/download", nil },
		PrepareRequest: func(req *http.Request) error {
			req.Header.Set("Authorization", "secret")
			req.Header.Set("X-Itch-Secret", "pw")
			return nil
		},
	}, settings)
	require.NoError(t, err)
	defer f.Close()

	data, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.Equal(t, fakeData, data)
	assert.Greater(t, finalRequests.Load(), int32(0))
}

// Range must survive the stripping: reading past offset 0 goes through the
// redirect with the right Range, or the data comes back wrong.
func Test_PrepareRequestKeepsRangeAcrossRedirect(t *testing.T) {
	// larger than htfs's forward-read distance, so reading near the end
	// needs a new ranged connection
	fakeData := make([]byte, 3*1024*1024)
	for i := range fakeData {
		fakeData[i] = byte(i % 251)
	}

	var sawOffsetRange atomic.Bool
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Empty(t, r.Header.Get("Authorization"))
		if rh := r.Header.Get("Range"); rh != "" && !strings.HasPrefix(rh, "bytes=0-") {
			sawOffsetRange.Store(true)
		}
		http.ServeContent(w, r, "file.bin", time.Time{}, strings.NewReader(string(fakeData)))
	}))
	defer storage.Close()

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, storage.URL+"/file.bin", http.StatusFound)
	}))
	defer api.Close()

	f, err := htfs.Open(context.Background(), htfs.Resource{
		GetURL: func(context.Context) (string, error) { return api.URL + "/download", nil },
		PrepareRequest: func(req *http.Request) error {
			req.Header.Set("Authorization", "secret")
			return nil
		},
	}, defaultSettings(t))
	require.NoError(t, err)
	defer f.Close()

	buf := make([]byte, 6)
	offset := int64(len(fakeData) - 100)
	_, err = f.ReadAt(buf, offset)
	require.NoError(t, err)
	assert.Equal(t, fakeData[offset:offset+6], buf)
	assert.True(t, sawOffsetRange.Load(), "expected a ranged request past offset 0")
}
