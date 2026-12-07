package grpccapture

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"regexp"
	"sort"
	"strings"

	"google.golang.org/grpc/metadata"
)

// redacted replaces a credential in the capture file.
const redacted = "[REDACTED]"

// sensitiveParts, sensitiveSegments and sensitiveSuffixes name metadata keys and message fields
// whose values are credentials. A key matches when it contains a part anywhere, has a segment
// (split on '-', '_' and '.') equal to a segment entry, or ends with a suffix. "auth" is a
// segment, not a part, so x-auth and x-auth-token match while :authority and author do not.
// Matching is case-insensitive, and a binary metadata key's "-bin" suffix is ignored, so
// authorization-bin matches like authorization. Message fields are protojson names
// (lowerCamelCase), so accessToken, apiKey and password match through their parts.
var (
	sensitiveParts = [...]string{
		"authorization", "cookie", "token", "secret", "password", "passwd", "credential",
		"signature", "api-key", "apikey", "access-key", "accesskey", "private-key", "privatekey",
		"session", "jwt", "ocp-apim-subscription-key", "x-functions-key",
	}
	sensitiveSegments = [...]string{"auth", "key"}
	sensitiveSuffixes = [...]string{"-key", "_key"}
)

func sensitiveKey(k string) bool {
	k = strings.TrimSuffix(strings.ToLower(k), "-bin")
	for _, p := range sensitiveParts {
		if strings.Contains(k, p) {
			return true
		}
	}
	for _, s := range sensitiveSuffixes {
		if strings.HasSuffix(k, s) {
			return true
		}
	}
	for _, seg := range strings.FieldsFunc(k, func(r rune) bool { return r == '-' || r == '_' || r == '.' }) {
		for _, s := range sensitiveSegments {
			if seg == s {
				return true
			}
		}
	}
	return false
}

// Value patterns masked wherever they appear: an HTTP-style bearer credential, or a basic one that
// decodes to user:password (the scheme is kept, the credential replaced), and a JWT (three
// base64url parts, the first a JSON header).
var (
	bearerPattern = regexp.MustCompile(`(?i)\b(bearer|basic)(\s+)[A-Za-z0-9\-._~+/]+=*`)
	jwtPattern    = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*`)
)

// redactor applies the built-in key list, the configured redactKeys and the value patterns.
type redactor struct {
	extra map[string]struct{}
}

func newRedactor(keys []string) redactor {
	r := redactor{extra: make(map[string]struct{}, len(keys))}
	for _, k := range keys {
		r.extra[normalizeKey(k)] = struct{}{}
	}
	return r
}

func normalizeKey(k string) string {
	return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(k)), "-bin")
}

// key reports whether a metadata key or message field's value is a credential.
func (r redactor) key(k string) bool {
	if sensitiveKey(k) {
		return true
	}
	_, ok := r.extra[normalizeKey(k)]
	return ok
}

// text masks bearer / basic credentials and JWTs in free text.
func (redactor) text(s string) string {
	s = bearerPattern.ReplaceAllStringFunc(s, func(m string) string {
		sub := bearerPattern.FindStringSubmatch(m)
		scheme, space, cred := sub[1], sub[2], m[len(sub[1])+len(sub[2]):]
		// "basic" is also an ordinary word: mask only what decodes to user:password.
		if strings.EqualFold(scheme, "basic") {
			dec, err := base64.StdEncoding.DecodeString(cred)
			if err != nil || !bytes.Contains(dec, []byte(":")) {
				return m
			}
		}
		return scheme + space + redacted
	})
	return jwtPattern.ReplaceAllString(s, redacted)
}

// message redacts a protojson document: the value of every sensitive field (whatever its type)
// becomes [REDACTED], and every other string value goes through text. The result is compact JSON
// with object keys in sorted order. A document that does not parse is returned through text.
func (r redactor) message(doc []byte) []byte {
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber() // keep numbers exactly as protojson wrote them
	var v any
	if err := dec.Decode(&v); err != nil {
		return []byte(r.text(string(doc)))
	}
	v = r.walk(v)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return []byte(r.text(string(doc)))
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

func (r redactor) walk(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, val := range t {
			if r.key(k) {
				t[k] = redacted
				continue
			}
			t[k] = r.walk(val)
		}
		return t
	case []any:
		for i := range t {
			t[i] = r.walk(t[i])
		}
		return t
	case string:
		return r.text(t)
	default:
		return v
	}
}

// metadata renders metadata as name -> comma-joined values, capped at metadataLimit in total.
// Keys are walked in sorted order so the same metadata always keeps the same entries at the
// cap; the bool reports that the cap dropped at least one key. A "-bin" key's values are binary
// and are written base64-encoded (standard alphabet, padded); a sensitive key's value is
// [REDACTED]; every other value goes through text.
func (r redactor) metadata(md metadata.MD) (map[string]string, bool) {
	out := make(map[string]string, len(md))
	keys := make([]string, 0, len(md))
	for k := range md {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	size := 0
	for _, k := range keys {
		var v string
		switch {
		case r.key(k):
			v = redacted
		case strings.HasSuffix(strings.ToLower(k), "-bin"):
			enc := make([]string, len(md[k]))
			for i, raw := range md[k] {
				enc[i] = base64.StdEncoding.EncodeToString([]byte(raw))
			}
			v = strings.Join(enc, ", ")
		default:
			v = r.text(strings.Join(md[k], ", "))
		}
		size += len(k) + len(v)
		if size > metadataLimit {
			return out, true
		}
		out[k] = v
	}
	return out, false
}
