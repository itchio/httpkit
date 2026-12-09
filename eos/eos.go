// Package eos stands for 'enhanced os': eos.Open opens local paths and
// http(s) URLs alike, the latter as seekable remote files (see htfs).
package eos

import (
	"context"
	"crypto/sha1"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/itchio/httpkit/eos/option"
	"github.com/itchio/httpkit/htfs"
	"github.com/itchio/httpkit/retrycontext"
	"github.com/pkg/errors"
)

var htfsLogLevel = os.Getenv("HTFS_DEBUG")
var htfsCheck = os.Getenv("HTFS_CHECK") == "1"

type File interface {
	io.Reader
	io.Closer
	io.ReaderAt
	io.Seeker

	Stat() (os.FileInfo, error)
}

// Open returns a File for a local path or an http(s) URL. A remote file is
// fetched with range requests and never renews its URL. For a remote file
// ctx governs its whole life, not just the open: reads in progress, URL
// renewals and retry sleeps all end once it is done.
//
// Any other "scheme://" string is an error (see urlScheme for what counts as
// one). Everything else is opened as a local file, including Windows drive
// paths such as C:\foo or C://foo and paths that merely contain "://".
func Open(ctx context.Context, name string, opts ...option.Option) (File, error) {
	if name == "/dev/null" {
		return &emptyFile{}, nil
	}

	if scheme, ok := urlScheme(name); ok {
		switch scheme {
		case "http", "https":
			if _, err := url.Parse(name); err != nil {
				// url.Parse's error includes the URL, which may carry secrets
				return nil, errors.Errorf("eos: invalid %s URL", scheme)
			}
			res := htfs.Resource{
				GetURL: func(context.Context) (string, error) { return name, nil },
			}
			return openResource(ctx, res, name, opts...)
		case "itchfs":
			return nil, errors.Errorf("itchfs:// URLs are no longer supported, open itch.io downloads with go-itchio's Client")
		default:
			return nil, errors.Errorf("eos: unsupported URL scheme %q", scheme)
		}
	}
	return os.Open(name)
}

// urlScheme returns the lowercased scheme of name if it looks like a URL:
// "scheme://..." where scheme is valid URL scheme syntax (RFC 3986: a letter,
// then letters, digits, '+', '-' or '.') and longer than one character, so
// that Windows drive paths like C://foo and local paths that merely contain
// "://" are not mistaken for URLs.
func urlScheme(name string) (string, bool) {
	i := strings.Index(name, "://")
	if i < 2 {
		return "", false
	}
	scheme := name[:i]
	for j, c := range scheme {
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if j == 0 && !isLetter {
			return "", false
		}
		if !isLetter && !(c >= '0' && c <= '9') && c != '+' && c != '-' && c != '.' {
			return "", false
		}
	}
	return strings.ToLower(scheme), true
}

// OpenResource opens a remote file described by res, honoring the same
// options and environment (HTFS_CHECK, HTFS_DEBUG) as Open. ctx governs the
// file's whole life, as with Open.
func OpenResource(ctx context.Context, res htfs.Resource, opts ...option.Option) (File, error) {
	return openResource(ctx, res, "", opts...)
}

// resourceCounter labels HTFS_DEBUG output for resources opened without a
// URL to fingerprint.
var resourceCounter atomic.Int64

// name labels HTFS_DEBUG output; when empty, each open gets its own label.
func openResource(ctx context.Context, res htfs.Resource, name string, opts ...option.Option) (File, error) {
	settings := option.DefaultSettings()
	for _, opt := range opts {
		opt.Apply(settings)
	}
	if name == "" {
		name = fmt.Sprintf("resource-%d", resourceCounter.Add(1))
	}

	f, err := htfs.Open(ctx, res, htfsSettings(settings, name))
	if err != nil {
		return nil, err
	}

	if htfsCheck || settings.ForceHTFSCheck {
		f.ForbidBacktracking = true

		f2, err := htfs.Open(ctx, res, htfsSettings(settings, name))
		if err != nil {
			f.Close()
			return nil, err
		}

		return &CheckingFile{
			Reference: f,
			Trainee:   f2,
		}, nil
	}

	return f, nil
}

func htfsSettings(settings *option.EOSSettings, name string) *htfs.Settings {
	s := &htfs.Settings{
		Client: settings.HTTPClient,
		RetrySettings: &retrycontext.Settings{
			MaxTries: settings.MaxTries,
			Consumer: settings.Consumer,
		},
		DumpStats: settings.HTFSDumpStats,
	}

	if htfsLogLevel != "" {
		fingerprint := fmt.Sprintf("%x", sha1.Sum([]byte(name)))[:7]
		s.Log = func(msg string) {
			fmt.Fprintf(os.Stderr, "[%s] %s\n", fingerprint, msg)
		}
		numericLevel, err := strconv.ParseInt(htfsLogLevel, 10, 64)
		if err == nil {
			s.LogLevel = int(numericLevel)
		}
	}
	return s
}

func Redact(name string) string {
	u, err := url.Parse(name)
	if err != nil {
		return name
	}

	return u.Path
}
