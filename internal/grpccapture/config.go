// Package grpccapture is the gRPC capture capability: it records a bounded sample of a run's
// gRPC calls (request message and metadata, response message or error, headers and trailers)
// as JSON lines in a file the caller provides.
//
// It observes calls through the go.k6.io/k6/v2/lib/netext/grpccapture hook that
// patches/k6-grpc-capture.patch adds to k6's gRPC stats handler, so the recording part
// builds only against the patched k6 that build.sh produces, which passes -tags k6patched (see
// hook.go). Without that tag the capability compiles to a no-op, which is how a plain
// `go test ./...` runs against stock k6.
//
// What it keeps: calls from at most maxCapturingVUs VUs (all VUs when unset), chosen by a
// seeded shuffle of the run's VU ids; at most one sample per (scenario, call name, status code);
// at most MaxSuccess distinct successful calls and MaxErrors failing ones, and, when set, at most
// MaxErrorsPerScenario failing ones per scenario; no OK call an exclude rule names. Messages are
// protojson, cut at 64 KB; each metadata map is cut at 16 KB.
//
// The file is opened for appending without O_CREATE and never through a symlink, so the
// capability never creates a file or follows a link; the caller pre-creates it. Nothing is
// written to stdout. Values under credential-bearing metadata keys and message fields (see
// sensitiveKey in redact.go, less allowKeys, or none when redactBuiltinKeys is false, plus redactKeys) are replaced with [REDACTED], and bearer / basic
// credentials and JWT-shaped strings are masked wherever they appear in metadata values, message
// bodies and status error text. No list can know every service's secrets, so treat the file as
// sensitive and review it before it leaves the machine.
package grpccapture

import (
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

const (
	// defaultMaxSuccess and defaultMaxErrors apply when the key is absent, so a section with
	// only a file still captures something. An explicit 0 keeps no call of that kind.
	defaultMaxSuccess = 10
	defaultMaxErrors  = 10
)

// hooksAvailable is HooksAvailable; a variable so the unit tests, which build against stock k6,
// can validate a section as a patched build would.
var hooksAvailable = HooksAvailable

// Config is the grpcCapture section. Present means capture is on.
//
// The optional counts are pointers: absent (or null) means "use the default", which is never
// confused with an explicit 0.
type Config struct {
	// File is the pre-created file samples are appended to. Required.
	File string `json:"file"`
	// TotalVUs is the number of VU ids (1..TotalVUs) capturing VUs are chosen from.
	TotalVUs int `json:"totalVUs"`
	// VUSeed seeds the shuffle that picks the capturing VUs; it is truncated to its low 32
	// bits (selectCapturingVUIDs documents the algorithm).
	VUSeed int64 `json:"vuSeed"`
	// MaxCapturingVUs caps how many VUs capture; absent means every VU (no cap). Must be >= 1
	// when set.
	MaxCapturingVUs *int `json:"maxCapturingVUs"`
	// MaxSuccess and MaxErrors cap the distinct successful and failing calls kept (defaults
	// defaultMaxSuccess and defaultMaxErrors; 0 keeps none of that kind).
	MaxSuccess *int `json:"maxSuccess"`
	MaxErrors  *int `json:"maxErrors"`
	// MaxErrorsPerScenario caps the failing calls kept per scenario; absent means no
	// per-scenario cap (MaxErrors still applies). Must be >= 1 when set.
	MaxErrorsPerScenario *int `json:"maxErrorsPerScenario"`
	// Exclude lists OK calls that are never kept.
	Exclude []ExcludeRule `json:"exclude"`
	// RedactKeys names extra metadata keys and message fields whose values are replaced with
	// [REDACTED], on top of the built-in credential list. Matched whole, ignoring case, '-', '_'
	// and '.', so card_number also matches protojson's cardNumber; a metadata key's "-bin"
	// suffix is ignored.
	RedactKeys []string `json:"redactKeys"`
	// AllowKeys names metadata keys and message fields the built-in credential list would mask
	// that are kept instead (pageToken, sessionId, a plain key field), matched like RedactKeys.
	// Only those keys are kept: authorization, cookie and every other built-in match stay masked,
	// and the value patterns still apply to the kept values. A key cannot be in both lists.
	AllowKeys []string `json:"allowKeys"`
	// RedactBuiltinKeys applies the built-in credential key list (sensitiveKey); absent means
	// true. false turns the whole list off: only RedactKeys and the value patterns then apply.
	// Prefer AllowKeys, which keeps named fields and leaves the rest of the list on.
	RedactBuiltinKeys *bool `json:"redactBuiltinKeys"`
	// CaptureMessages records request and response message bodies; absent means true. false
	// keeps metadata, status and error text only.
	CaptureMessages *bool `json:"captureMessages"`
}

// ExcludeRule names calls by their row name or full method. A path rule compares with one
// leading "/" trimmed from both sides; a regex rule (Go RE2 syntax) is tried with and without
// it. A regex that does not compile is skipped with a warning on stderr naming the rule's index:
// the run goes on and keeps the calls that rule was meant to drop.
type ExcludeRule struct {
	Pattern string `json:"pattern"`
	Regex   bool   `json:"regex"`
}

// Validate checks the section. It fails on a binary without the k6 gRPC hooks (a stock k6
// build), where the section would otherwise be accepted and record nothing.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.File) == "" {
		return errors.New("grpcCapture.file: required")
	}
	if c.TotalVUs < 0 {
		return fmt.Errorf("grpcCapture.totalVUs: must not be negative (got %d)", c.TotalVUs)
	}
	for _, f := range []struct {
		name string
		v    *int
		min  int
	}{
		{"maxCapturingVUs", c.MaxCapturingVUs, 1},
		{"maxSuccess", c.MaxSuccess, 0},
		{"maxErrors", c.MaxErrors, 0},
		{"maxErrorsPerScenario", c.MaxErrorsPerScenario, 1},
	} {
		if f.v != nil && *f.v < f.min {
			return fmt.Errorf("grpcCapture.%s: must be >= %d when set (got %d); omit it for the default", f.name, f.min, *f.v)
		}
	}
	// A regex exclude rule that does not compile is not an error here: an exclude rule only trims
	// what is captured, so resolve skips it with a warning rather than failing the whole run.
	for i, r := range c.Exclude {
		if r.Pattern == "" {
			return fmt.Errorf("grpcCapture.exclude[%d].pattern: required", i)
		}
	}
	redact := make(map[string]struct{}, len(c.RedactKeys))
	for i, k := range c.RedactKeys {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("grpcCapture.redactKeys[%d]: must not be empty", i)
		}
		redact[normalizeKey(k)] = struct{}{}
	}
	for i, k := range c.AllowKeys {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("grpcCapture.allowKeys[%d]: must not be empty", i)
		}
		if _, both := redact[normalizeKey(k)]; both {
			return fmt.Errorf("grpcCapture.allowKeys[%d]: also named in redactKeys; a key is either masked or kept", i)
		}
		if _, core := alwaysMaskedKeys[normalizeKey(k)]; core {
			return fmt.Errorf("grpcCapture.allowKeys[%d]: %q always holds a credential and cannot be kept", i, k)
		}
	}
	if !hooksAvailable {
		return errors.New("grpcCapture: this k6 binary has no gRPC hooks (it was not built with the " +
			"patches in xk6-load-toolkit's build.sh), so it cannot capture gRPC calls")
	}
	return nil
}

// excludeRule is a compiled ExcludeRule.
type excludeRule struct {
	pattern string
	regex   *regexp.Regexp
}

// matches reports whether the rule names a call. k6's call name and full method start with
// "/" (/pkg.Service/Method) while a rule is usually written without it.
func (r excludeRule) matches(name string) bool {
	if name == "" {
		return false
	}
	bare := strings.TrimPrefix(name, "/")
	if r.regex != nil {
		return r.regex.MatchString(name) || r.regex.MatchString(bare)
	}
	return bare == strings.TrimPrefix(r.pattern, "/")
}

// noLimit stands for "no cap" in the resolved configuration.
const noLimit = int(^uint(0) >> 1)

// config is the resolved capture configuration.
type config struct {
	path                 string
	totalVUs             int
	seed                 uint32
	maxCapturingVUs      int
	maxUniqueSuccess     int
	maxUniqueError       int
	maxErrorsPerScenario int
	exclude              []excludeRule
	redact               redactor
	captureMessages      bool
}

// resolve fills the defaults. A regex exclude rule that does not compile is skipped with one line
// on warn naming its index (not its pattern, which is user input).
func resolve(c *Config, warn io.Writer) config {
	cfg := config{
		path:                 c.File,
		totalVUs:             max(c.TotalVUs, 1),
		seed:                 uint32(c.VUSeed), //nolint:gosec // documented 32-bit truncation
		maxCapturingVUs:      intOr(c.MaxCapturingVUs, noLimit),
		maxUniqueSuccess:     intOr(c.MaxSuccess, defaultMaxSuccess),
		maxUniqueError:       intOr(c.MaxErrors, defaultMaxErrors),
		maxErrorsPerScenario: intOr(c.MaxErrorsPerScenario, noLimit),
		redact:               newRedactor(c.RedactKeys, c.AllowKeys, c.RedactBuiltinKeys == nil || *c.RedactBuiltinKeys),
		captureMessages:      c.CaptureMessages == nil || *c.CaptureMessages,
	}
	for i, r := range c.Exclude {
		rule := excludeRule{pattern: r.Pattern}
		if r.Regex {
			re, err := regexp.Compile(r.Pattern)
			if err != nil {
				if warn != nil {
					fmt.Fprintf(warn, "[grpc-capture] grpcCapture.exclude[%d]: the regex does not compile (Go RE2 syntax); the rule is skipped\n", i)
				}
				continue
			}
			rule.regex = re
		}
		cfg.exclude = append(cfg.exclude, rule)
	}
	return cfg
}

// resolveForRun is resolve with warnings on stderr, as Register uses it.
func resolveForRun(c *Config) config { return resolve(c, os.Stderr) }

func intOr(v *int, def int) int {
	if v == nil {
		return def
	}
	return *v
}

// selectCapturingVUIDs picks the capturing VUs. The algorithm is part of this extension's
// documented behaviour and is pinned by golden vectors in capture_test.go, so the same seed and
// n pick the same VUs in every release:
//
//	ids = [1, 2, ..., n]; s = seed (uint32)
//	for i = n-1 down to 1: s = 1664525*s + 1013904223 (mod 2^32); j = s mod (i+1); swap ids[i], ids[j]
//	keep ids[0 : min(n, limit)]
//
// A caller that needs to know which VUs capture can compute the same set from this definition.
func selectCapturingVUIDs(n int, seed uint32, limit int) map[uint64]struct{} {
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	s := seed
	for i := n - 1; i > 0; i-- {
		s = 1664525*s + 1013904223
		j := int(s % uint32(i+1)) //nolint:gosec // i+1 <= n, which came from a positive int
		ids[i], ids[j] = ids[j], ids[i]
	}
	count := min(n, limit)
	out := make(map[uint64]struct{}, count)
	for _, id := range ids[:count] {
		out[id] = struct{}{}
	}
	return out
}
