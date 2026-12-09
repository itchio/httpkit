package eos

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/itchio/httpkit/eos/option"
	"github.com/itchio/httpkit/htfs"
	"github.com/stretchr/testify/assert"
)

func Test_OpenEmptyFile(t *testing.T) {
	f, err := Open(context.Background(), "/dev/null")
	assert.NoError(t, err)

	s, err := f.Stat()
	assert.NoError(t, err)

	assert.EqualValues(t, 0, s.Size())
	assert.False(t, s.IsDir())
	assert.EqualValues(t, "/dev/null", s.Name())
	assert.Nil(t, s.Sys())
	assert.EqualValues(t, 0644, s.Mode())
	assert.EqualValues(t, time.Time{}, s.ModTime())

	buf := make([]byte, 1)

	_, err = f.Read(buf)
	assert.Error(t, err)

	_, err = f.ReadAt(buf, 0)
	assert.Error(t, err)

	assert.NoError(t, f.Close())
}

func Test_OpenLocalFile(t *testing.T) {
	mainDir, err := os.MkdirTemp("", "eos-local")
	assert.NoError(t, err)
	defer os.RemoveAll(mainDir)

	assert.NoError(t, os.MkdirAll(mainDir, 0755))

	fileName := filepath.Join(mainDir, "some-file")
	assert.NoError(t, os.WriteFile(fileName, []byte{4, 2, 6, 9}, 0644))

	f, err := Open(context.Background(), fileName)
	assert.NoError(t, err)

	s, err := f.Stat()
	assert.NoError(t, err)

	assert.EqualValues(t, 4, s.Size())
	assert.NoError(t, f.Close())
}

func Test_OpenResource(t *testing.T) {
	fakeData := []byte("aaaabbbb")

	var gotAuth []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		w.Header().Set("content-length", fmt.Sprintf("%d", len(fakeData)))
		w.WriteHeader(200)
		w.Write(fakeData)
	}))
	defer server.Close()

	res := htfs.Resource{
		GetURL: func(context.Context) (string, error) { return server.URL + "/file", nil },
		PrepareRequest: func(req *http.Request) error {
			req.Header.Set("Authorization", "secret")
			return nil
		},
	}

	f, err := OpenResource(context.Background(), res, option.WithHTTPClient(server.Client()))
	assert.NoError(t, err)

	stats, err := f.Stat()
	assert.NoError(t, err)
	assert.EqualValues(t, len(fakeData), stats.Size())
	assert.NoError(t, f.Close())

	assert.NotEmpty(t, gotAuth)
	for _, auth := range gotAuth {
		assert.Equal(t, "secret", auth)
	}

	// HTFS_CHECK mode opens the resource twice
	f, err = OpenResource(context.Background(), res, option.WithHTTPClient(server.Client()), option.WithHTFSCheck())
	assert.NoError(t, err)
	_, ok := f.(*CheckingFile)
	assert.True(t, ok, "expected a CheckingFile")
	assert.NoError(t, f.Close())
}

func Test_OpenSchemes(t *testing.T) {
	_, err := Open(context.Background(), "nofs:///not-quite")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported URL scheme")

	_, err = Open(context.Background(), "itchfs:///upload/1/download?api_key=x")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no longer supported")
	assert.NotContains(t, err.Error(), "api_key")

	// a malformed http(s) URL is reported as such, without echoing it
	_, err = Open(context.Background(), "https://example.com/%zz?api_key=secret")
	assert.ErrorContains(t, err, "invalid https URL")
	assert.NotContains(t, err.Error(), "secret")

	// Windows drive paths parse as URLs with a one-letter scheme: they must
	// still be opened as local files, not rejected.
	for _, name := range []string{`C:\does\not\exist.zip`, `C:/does/not/exist.zip`, `C://does/not/exist.zip`, `d:\x`} {
		_, err = Open(context.Background(), name)
		assert.Error(t, err, name)
		assert.True(t, os.IsNotExist(err), "%s: want a not-exist error from os.Open, got %v", name, err)
	}
}

func Test_Htfs(t *testing.T) {
	fakeData := []byte("aaaabbbb")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("content-length", fmt.Sprintf("%d", len(fakeData)))
		w.WriteHeader(200)
		w.Write(fakeData)
	}))
	defer server.CloseClientConnections()

	f, err := Open(context.Background(), server.URL)
	assert.NoError(t, err)

	s, err := f.Stat()
	assert.NoError(t, err)
	assert.EqualValues(t, len(fakeData), s.Size())

	readData, err := io.ReadAll(f)
	assert.NoError(t, err)
	assert.EqualValues(t, fakeData, readData)

	assert.NoError(t, f.Close())
}

// Local paths that merely contain "://" are files, not URLs.
func Test_OpenLocalPathContainingSchemeSeparator(t *testing.T) {
	if runtime.GOOS == "windows" {
		// ':' can't appear in a file name on Windows; C://foo is covered
		// by Test_OpenSchemes
		t.Skip("needs a directory named a:")
	}
	dir := filepath.Join(t.TempDir(), "a:")
	assert.NoError(t, os.MkdirAll(dir, 0o755))
	path := filepath.Join(dir, "b")
	assert.NoError(t, os.WriteFile(path, []byte("hi"), 0o644))

	name := filepath.Dir(dir) + "/a://b"
	f, err := Open(context.Background(), name)
	if assert.NoError(t, err) {
		assert.NoError(t, f.Close())
	}
}
