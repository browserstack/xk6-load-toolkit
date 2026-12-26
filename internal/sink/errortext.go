package sink

import (
	"regexp"
	"strings"
)

// maxErrorMessageRunes caps the message statusMessageWithError writes.
const maxErrorMessageRunes = 256

// k6's error text can quote the request URL and headers: drop URL credentials,
// query strings, fragments, bearer and basic credentials and JWTs before the text is
// stored. Go writes a URL as a %q string, so a quoted one ends at its closing quote
// and may hold spaces and escaped quotes; an unquoted one ends at a space. A JWT header
// is base64 of `{`: "eyJ" when compact, "ew"/"ey" plus 14+ chars when it has whitespace.
// jwtRe captures the preceding non-alphanumeric char (RE2 has no lookbehind, and `_`
// is a word character so `\b` would miss it).
var (
	quotedUserinfoRe = regexp.MustCompile(`(?i)("https?://)(?:[^"\\/?#]|\\.)*@`)
	quotedQueryRe    = regexp.MustCompile(`(?i)("https?://(?:[^"\\?#]|\\.)*)[?#](?:[^"\\]|\\.)*`)
	urlUserinfoRe    = regexp.MustCompile(`(?i)(https?://)[^\s/"?#]+@`)
	urlQueryRe       = regexp.MustCompile(`(?i)(https?://[^\s"?#]+)[?#][^\s"]*`)
	credentialRe     = regexp.MustCompile(`(?i)\b(bearer|basic)\s+\S+`)
	jwtRe            = regexp.MustCompile(`(^|[^A-Za-z0-9])e(?:yJ[A-Za-z0-9_-]+|[wy][A-Za-z0-9_-]{14,})\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*`)
)

func redactErrorText(text string) string {
	text = quotedUserinfoRe.ReplaceAllString(text, "$1")
	text = quotedQueryRe.ReplaceAllString(text, "$1")
	text = urlUserinfoRe.ReplaceAllString(text, "$1")
	text = urlQueryRe.ReplaceAllString(text, "$1")
	text = credentialRe.ReplaceAllString(text, "$1 [REDACTED]")
	return jwtRe.ReplaceAllString(text, "${1}[REDACTED]")
}

// statusMessageWithError is statusMessage, except that a failed HTTP request
// reads "error_code=<code> <text>" from k6's error_code and error tags, on one
// line. The code is 0 when k6 set only the text; with neither tag it stays "Error".
func statusMessageWithError(v *rowView) string {
	msg := statusMessage(v)
	if v.proto != "" || v.ws || msg == "OK" {
		return msg
	}
	code := strings.TrimSpace(v.tags["error_code"])
	text := strings.TrimSpace(v.tags["error"])
	if code == "" && text == "" {
		return msg
	}
	detail := "error_code=" + nonEmpty(code, "0") + " " + redactErrorText(text)
	return truncateRunes(strings.Join(strings.Fields(detail), " "), maxErrorMessageRunes)
}
