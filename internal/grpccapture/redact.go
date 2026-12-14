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
// base64url parts, the first a JSON header). "bearer" is also an ordinary word, so a bearer
// credential must look like one (bearerCredential).
var (
	bearerPattern = regexp.MustCompile(`(?i)\b(bearer|basic)(\s+)[A-Za-z0-9\-._~+/]+=*`)
	jwtPattern    = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*`)
)

// bearerCredential reports whether the word after "bearer" is a credential rather than prose
// ("the bearer of bad news"): at least 20 characters, or at least 8 with a digit or one of the
// token68 symbols. Real bearer tokens are long and random; English words are neither. The caller
// strips trailing periods first, so a sentence ending in "bearer credentials." stays prose.
func bearerCredential(cred string) bool {
	cred = strings.TrimRight(cred, "=")
	if len(cred) >= 20 {
		return true
	}
	return len(cred) >= 8 && strings.ContainsAny(cred, "0123456789-._~+/")
}

// redactor applies the built-in key list (unless turned off, and except the allowKeys it keeps),
// the configured redactKeys and the value patterns.
type redactor struct {
	extra     map[string]struct{}
	allow     map[string]struct{}
	noBuiltin bool
}

// newRedactor builds a redactor. builtin false drops the built-in key list; allow names keys the
// built-in list would mask that are kept instead. redactKeys and the value patterns apply either
// way.
func newRedactor(keys, allow []string, builtin bool) redactor {
	return redactor{extra: normalizedSet(keys), allow: normalizedSet(allow), noBuiltin: !builtin}
}

func normalizedSet(keys []string) map[string]struct{} {
	if len(keys) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		set[normalizeKey(k)] = struct{}{}
	}
	return set
}

// alwaysMaskedParts are the words allowKeys may not keep (in normalizeKey form): a key containing
// one (client_secret, db_password, x-goog-api-key, private-key) holds a credential whatever the
// service, so an allowKeys entry naming it is a configuration error. "token" is not here: pageToken
// and its kind are what allowKeys exists for.
var alwaysMaskedParts = []string{
	"authorization", "cookie", "password", "passwd", "secret", "credential", "privatekey", "apikey",
}

// alwaysMasked reports whether allowKeys may not keep key k (already in normalizeKey form).
func alwaysMasked(k string) bool {
	for _, part := range alwaysMaskedParts {
		if strings.Contains(k, part) {
			return true
		}
	}
	return false
}

// normalizeKey folds a redactKeys entry and a metadata key or message field to one form: lower
// case, a "-bin" suffix dropped, and '-', '_' and '.' removed, so card_number, card-number and
// protojson's lowerCamelCase cardNumber all match one entry.
func normalizeKey(k string) string {
	k = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(k)), "-bin")
	return strings.Map(func(r rune) rune {
		if r == '-' || r == '_' || r == '.' {
			return -1
		}
		return r
	}, k)
}

// key reports whether a metadata key or message field's value is a credential: a redactKeys
// entry, or a built-in match that allowKeys does not keep.
func (r redactor) key(k string) bool {
	if len(r.extra) == 0 && len(r.allow) == 0 {
		return !r.noBuiltin && sensitiveKey(k)
	}
	n := normalizeKey(k)
	if _, ok := r.extra[n]; ok {
		return true
	}
	if r.noBuiltin {
		return false
	}
	if _, kept := r.allow[n]; kept {
		return false
	}
	return sensitiveKey(k)
}

// text masks bearer / basic credentials and JWTs in free text.
func (redactor) text(s string) string {
	s = bearerPattern.ReplaceAllStringFunc(s, func(m string) string {
		sub := bearerPattern.FindStringSubmatch(m)
		scheme, space, cred := sub[1], sub[2], m[len(sub[1])+len(sub[2]):]
		// A '.' is a token68 character but also ends a sentence: trailing periods are judged and
		// kept as punctuation ("invalid bearer credentials." is prose). Neither base64 nor a
		// bearer token ends in '.'; a JWT is masked by jwtPattern below.
		core := strings.TrimRight(cred, ".")
		tail := cred[len(core):]
		// "basic" is also an ordinary word: mask only what decodes to user:password.
		if !strings.EqualFold(scheme, "basic") && !bearerCredential(core) {
			return m
		}
		if strings.EqualFold(scheme, "basic") {
			dec, err := base64.StdEncoding.DecodeString(core)
			if err != nil || !bytes.Contains(dec, []byte(":")) {
				return m
			}
		}
		return scheme + space + redacted + tail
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
