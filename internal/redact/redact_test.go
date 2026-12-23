package redact

import (
	"errors"
	"fmt"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestURL(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "password is masked",
			raw:  "amqp://guest:secret@localhost:5672/vhost",
			want: "amqp://guest:xxxxx@localhost:5672/vhost",
		},
		{
			name: "no credentials",
			raw:  "amqp://localhost:5672/",
			want: "amqp://localhost:5672/",
		},
		{
			name: "user without password",
			raw:  "redis://user@localhost:6379/0",
			want: "redis://user@localhost:6379/0",
		},
		{
			name: "password that ends the host early is not echoed",
			raw:  "amqp://guest:/s3cret@localhost:5672/",
			want: "<invalid url>",
		},
		{
			name: "digits then slash in the password are not echoed",
			raw:  "amqp://guest:1234/s3cret@localhost:5672/",
			want: "<invalid url>",
		},
		{
			name: "query mark in the password is not echoed",
			raw:  "amqp://guest:?s3cret@localhost:5672/",
			want: "<invalid url>",
		},
		{
			name: "invalid url is not echoed",
			raw:  "://guest:secret@bad",
			want: "<invalid url>",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, URL(tt.raw))
		})
	}
}

func TestErr(t *testing.T) {
	t.Run("url.Error is redacted in place", func(t *testing.T) {
		_, parseErr := url.Parse("amqp://guest:secret@localhost:56x72/")
		require.Error(t, parseErr)

		// As the callers do: redact before wrapping, since fmt.Errorf renders
		// its message eagerly.
		err := fmt.Errorf("invalid broker URL: %w", Err(parseErr))

		assert.NotContains(t, err.Error(), "secret")
		assert.Contains(t, err.Error(), "<invalid url>")
		assert.ErrorAs(t, err, new(*url.Error))
	})

	t.Run("malformed URL: the inner error cannot leak the password", func(t *testing.T) {
		for _, raw := range []string{
			"amqp://guest:s3cret/x@localhost:5672/",  // "/" read as the end of host:port
			"amqp://guest:s3cret%zz@localhost:5672/", // bad escape, quoted as is
		} {
			_, parseErr := url.Parse(raw)
			require.Error(t, parseErr, raw)
			require.Contains(t, parseErr.Error(), "s3cret", "the unredacted error leaks it")

			err := fmt.Errorf("invalid broker URL: %w", Err(parseErr))

			assert.NotContains(t, err.Error(), "s3cret", raw)
			assert.Contains(t, err.Error(), "malformed URL", raw)
		}
	})

	t.Run("malformed URL without userinfo keeps its details", func(t *testing.T) {
		_, parseErr := url.Parse("amqp://localhost:56x72/")
		require.Error(t, parseErr)

		assert.Contains(t, Err(parseErr).Error(), "invalid port")
	})

	t.Run("other errors are unchanged", func(t *testing.T) {
		orig := errors.New("connection refused")

		assert.Same(t, orig, Err(orig))
	})

	t.Run("nil stays nil", func(t *testing.T) {
		assert.NoError(t, Err(nil))
	})
}
