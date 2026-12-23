// Package redact strips secrets from values before they are logged.
package redact

import (
	"errors"
	"net/url"
	"strings"
)

// URL returns raw with any password replaced by "xxxxx", so broker and
// backend URLs can be logged safely. It returns "<invalid url>" when raw
// cannot be parsed, rather than echoing something that may hold a secret,
// and also when raw has an "@" yet parses without userinfo: an unescaped
// "/", "?" or "#" in the password ends the host early, so that
// "amqp://user:/secret@host/" parses as host "user:" and path
// "/secret@host/", and the password would be echoed as the path.
func URL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || (u.User == nil && hasUserinfo(raw)) {
		return "<invalid url>"
	}
	return u.Redacted()
}

// Err redacts the URL of any *url.Error in err's chain, in place, and returns
// err. url.Parse and amqp.Dial report a malformed URL as a *url.Error whose
// message quotes the raw URL, password included. Its inner error can quote
// part of the password too: an unescaped "/" in the password makes url.Parse
// read what precedes it as a port (invalid port ":s3cret"), and a bad
// escape is quoted as is. So when the URL is malformed and has userinfo, the
// inner error is replaced as well. Call Err before wrapping err: fmt.Errorf
// renders the message of what it wraps when it is called.
func Err(err error) error {
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		if _, parseErr := url.Parse(urlErr.URL); parseErr != nil && hasUserinfo(urlErr.URL) {
			urlErr.Err = errMalformedWithUserinfo
		}
		urlErr.URL = URL(urlErr.URL)
	}
	return err
}

var errMalformedWithUserinfo = errors.New(
	"malformed URL (details hidden, as they may include the password; " +
		"percent-encode special characters such as / ? # @ % in it)",
)

// hasUserinfo reports whether raw has a user[:password]@ part, judged from
// the text alone since raw may not parse.
func hasUserinfo(raw string) bool {
	if _, rest, ok := strings.Cut(raw, "://"); ok {
		raw = rest
	}
	return strings.Contains(raw, "@")
}
