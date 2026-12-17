package sink

import (
	"regexp"
	"strings"
)

// maxErrorMessageRunes caps the message statusMessageWithError writes.
const maxErrorMessageRunes = 256

// k6's error text can quote the request URL and headers: drop URL credentials,
// query strings, fragments and bearer tokens before the text is stored.
var (
	urlUserinfoRe = regexp.MustCompile(`(?i)(https?://)[^\s/"'?#]+@`)
	urlQueryRe    = regexp.MustCompile(`(?i)(https?://[^\s"'?#]+)[?#][^\s"']*`)
	bearerRe      = regexp.MustCompile(`(?i)\bbearer\s+\S+`)
)

func redactErrorText(text string) string {
	text = urlUserinfoRe.ReplaceAllString(text, "$1")
	text = urlQueryRe.ReplaceAllString(text, "$1")
	return bearerRe.ReplaceAllString(text, "Bearer REDACTED")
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
