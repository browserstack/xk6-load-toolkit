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
// What it keeps: calls from at most maxCapturingVUs VUs, chosen by a seeded shuffle of the
// run's VU ids; at most one sample per (scenario, call name, status code); at most
// MaxSuccess distinct successful calls and MaxErrors failing ones, and at most
// MaxErrorsPerScenario failing ones per scenario; no OK call an exclude rule names.
// Messages are protojson, cut at 64 KB; each metadata map is cut at 16 KB.
//
// The file is opened for appending without O_CREATE and with O_NOFOLLOW, so the capability
// never creates a file or follows a link; the caller pre-creates it. Nothing is written to
// stdout. Metadata values under credential-bearing keys (see sensitiveKey in capture.go) are
// replaced with [REDACTED]; every other key is written as received. The list cannot know every
// service's custom header names, so treat the file as sensitive and review it before it leaves
// the machine.
package grpccapture

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

const (
	defaultMaxCapturingVUs      = 20
	defaultMaxErrorsPerScenario = 13
)

// Config is the grpcCapture section. Present means capture is on.
type Config struct {
	// File is the pre-created file samples are appended to. Required.
	File string `json:"file"`
	// TotalVUs is the number of VU ids (1..TotalVUs) capturing VUs are chosen from.
	TotalVUs int `json:"totalVUs"`
	// VUSeed seeds the shuffle that picks the capturing VUs; it is truncated to 32 bits, as
	// JavaScript's `seed >>> 0` does, so any implementation of this shuffle picks the same VUs.
	VUSeed int64 `json:"vuSeed"`
	// MaxCapturingVUs caps how many VUs capture (default 20).
	MaxCapturingVUs int `json:"maxCapturingVUs"`
	// MaxSuccess and MaxErrors cap the distinct successful and failing calls kept.
	MaxSuccess int `json:"maxSuccess"`
	MaxErrors  int `json:"maxErrors"`
	// MaxErrorsPerScenario caps the failing calls kept per scenario (default 13).
	MaxErrorsPerScenario int `json:"maxErrorsPerScenario"`
	// Exclude lists OK calls that are never kept.
	Exclude []ExcludeRule `json:"exclude"`
}

// ExcludeRule names calls by their row name or full method. A path rule compares with one
// leading "/" trimmed from both sides; a regex rule is tried with and without it. A regex that
// does not compile (Go RE2 syntax) excludes nothing, so a rule written for another regex
// engine never stops a run.
type ExcludeRule struct {
	Pattern string `json:"pattern"`
	Regex   bool   `json:"regex"`
}

// Validate checks the section.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.File) == "" {
		return errors.New("grpcCapture.file: required")
	}
	for name, v := range map[string]int{
		"totalVUs": c.TotalVUs, "maxCapturingVUs": c.MaxCapturingVUs, "maxSuccess": c.MaxSuccess,
		"maxErrors": c.MaxErrors, "maxErrorsPerScenario": c.MaxErrorsPerScenario,
	} {
		if v < 0 {
			return fmt.Errorf("grpcCapture.%s: must not be negative (got %d)", name, v)
		}
	}
	for i, r := range c.Exclude {
		if r.Pattern == "" {
			return fmt.Errorf("grpcCapture.exclude[%d].pattern: required", i)
		}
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
}

// resolve fills the defaults. Call it on a validated Config.
func resolve(c *Config) config {
	cfg := config{
		path:                 c.File,
		totalVUs:             max(c.TotalVUs, 1),
		seed:                 uint32(c.VUSeed), //nolint:gosec // documented 32-bit truncation
		maxCapturingVUs:      c.MaxCapturingVUs,
		maxUniqueSuccess:     c.MaxSuccess,
		maxUniqueError:       c.MaxErrors,
		maxErrorsPerScenario: c.MaxErrorsPerScenario,
	}
	if cfg.maxCapturingVUs == 0 {
		cfg.maxCapturingVUs = defaultMaxCapturingVUs
	}
	if cfg.maxErrorsPerScenario == 0 {
		cfg.maxErrorsPerScenario = defaultMaxErrorsPerScenario
	}
	for _, r := range c.Exclude {
		rule := excludeRule{pattern: r.Pattern}
		if r.Regex {
			re, err := regexp.Compile(r.Pattern)
			if err != nil {
				continue
			}
			rule.regex = re
		}
		cfg.exclude = append(cfg.exclude, rule)
	}
	return cfg
}

// selectCapturingVUIDs picks the capturing VUs: a seeded Fisher-Yates shuffle of 1..n with a
// 32-bit LCG (s = 1664525*s + 1013904223), keeping the first min(n, limit) ids. The same seed
// and n always pick the same VUs, so another capturer using this shuffle samples them too.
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
