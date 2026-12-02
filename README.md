# xk6-load-toolkit

A [k6](https://github.com/grafana/k6) extension with three independent,
configuration-driven capabilities:

| Capability | Registered as | Config section |
|---|---|---|
| Row sink | output `load-toolkit-sink` | `sink` |
| Request-rate limiter | JS module `k6/x/load-toolkit/throughput` | `throughput` |
| Tag filter | JS module `k6/x/load-toolkit/tagfilter` | `tagFilter` |

Build it into k6 with [xk6](https://github.com/grafana/xk6):

```sh
xk6 build --with github.com/browserstack/xk6-load-toolkit=.
```

## Configuration

Everything is configured by one JSON document in the environment variable
`XK6_LOAD_TOOLKIT_CONFIG`. The extension reads it at process start, validates
it, and removes it (and any variable listed in `env.unset`) from the environment
before k6 builds `__ENV`, so scripts cannot read it through `__ENV`. Removing a
variable does not scrub the process's initial environment block (on Linux,
`/proc/self/environ`), so never put credentials in the configuration.

- A missing section switches that capability off: the limiter grants
  everything, the filter runs everything, and the sink accepts samples and
  writes nothing.
- An invalid document stops k6 at startup with a fixed message that contains no
  configuration detail. If `XK6_LOAD_TOOLKIT_DIAGNOSTICS` names a file, the
  reason (with the failing path, e.g. `sink.columns[3].from[0]`) is written there.
- Unknown fields are rejected, so a typo fails fast.
- The variables in `env.unset` are removed even when the document is rejected:
  a lenient pass reads only that list first. If the document is not readable
  JSON at all, k6 exits at process start (exit code 104) before any script code
  runs. Whatever produces the variable must emit valid JSON, with `env` before the
  other sections so the list is read even if a later field is malformed.

```json
{
  "version": 1,
  "env": { "unset": ["SOME_SECRET"] },
  "throughput": { "podRps": 50 },
  "tagFilter": { "include": "{\"group\":[\"Checkout\"]}" },
  "sink": { "...": "see below" }
}
```

### `throughput`

| Key | Meaning |
|---|---|
| `podRps` | grants per rolling second for this process, `>= 1`; fractions truncate |
| `traceFile` | optional: periodically write every grant's timestamp (ns) here |
| `traceCap` | optional: maximum grants traced (default 500000) |
| `schedule` | instead of `podRps`: a time-varying ceiling (below) |

The JS module exports `_enabled()`, `_rate()`, `_acquire()`, `_acquireN(n)`,
`_acquireUpTo(n)`, `_scheduled()` and `_dumpTrace()`. One limiter is shared by
every VU in the process. A section that is invalid whatever the time is (a bad
`podRps`, malformed or inconsistent `stages`, a `t0Ms` that is not a number) is
rejected when the configuration loads, like any invalid document: the
`load-toolkit-sink` output then refuses to start, so k6 stops before any VU
runs. Only a schedule whose `t0Ms` is outside its window, which depends on the
clock, is found later, when the first VU or gRPC call builds the limiter. Either
way, `_enabled()` throws, and the first paced gRPC call aborts the test run (k6
exits with code 104 and the error), so a misconfigured run, with or without the
sink, never runs unthrottled or loops through failed calls.

`schedule` follows a piecewise-linear rate: for every t, grants in (t-1s, t]
never exceed floor(W(t)), the integral of the rate over that second.

| Key | Meaning |
|---|---|
| `stages` | JSON string: 1..30 segments `{fromRps, toRps, durationSec}`, at most 4096 bytes; integer rps >= 0, durationSec 1..86400, each segment starting where the last ended, total <= 86400s, peak >= 1 |
| `durationSec`, `peakRps` | strings that must equal the stages' total and peak |
| `t0Ms` | string, the schedule start in Unix ms (shared by every process of a run); must be at most 60s ahead and not past the end |
| `warmupSec` | number; excluded from the per-stage delivery log lines only |

Setting `schedule` together with `podRps` is an error. `_acquireUpTo(n)` takes
1..n grants at one instant and returns how many, so a batch can be sent in
slices that each fit the ceiling.

gRPC calls are paced too, with no script change: when the section is present
(valid or not; with no `throughput` section gRPC calls are never paced or failed),
the limiter is registered with the k6 gRPC hooks (see [k6 patches](#k6-patches)),
and each unary call and each stream open takes one grant from the same limiter
before it starts, so HTTP and gRPC share one rate. Messages inside a stream take
nothing, and neither does the server-reflection stream `connect({ reflect: true })`
opens: it is connection setup, not a call, and the sink writes no row for it. The wait runs on the call's own context, so a call whose deadline passes
while it waits fails with `DEADLINE_EXCEEDED` and is recorded as a failed call.

### `tagFilter`

`include` or `exclude` is a JSON string `{"test":[...],"group":[...],"scenario":[...]}`.
Include wins when both are set; a rule that does not parse leaves the filter off.
Levels are OR'd. `test` and `scenario` match exactly; a `group` entry matches its
group and every nested group (`A` matches `::A::B`). The JS module exports
`_mode()`, `_shouldRunRequest(tags)`, `_shouldRunGroup(name)` and
`_shouldRunScenario(name)`.

### `grpcCapture`

Records a bounded sample of the run's gRPC calls (request message and metadata,
response message or error, headers and trailers) as JSON lines in `file`. It
uses the k6 gRPC hooks (see [k6 patches](#k6-patches)), so it sees every call
whatever way the script imports `k6/net/grpc`.

| Key | Meaning |
|---|---|
| `file` | required: a file the caller created; samples are appended (opened without `O_CREATE` and with `O_NOFOLLOW`) |
| `totalVUs` | the VU ids (1..totalVUs) capturing VUs are chosen from (default 1) |
| `vuSeed` | seed of the shuffle that picks the capturing VUs (truncated to 32 bits) |
| `maxCapturingVUs` | how many VUs capture (default 20) |
| `maxSuccess`, `maxErrors` | distinct successful / failing calls kept |
| `maxErrorsPerScenario` | failing calls kept per scenario (default 13) |
| `exclude` | `[{ "pattern": "...", "regex": false }]`: OK calls never kept, matched on the call name or full method with one leading `/` trimmed; a regex that does not compile (RE2) is skipped |

One sample is kept per (scenario, call name, status code). Messages are
protojson, cut at 64 KB; each metadata map is cut at 16 KB. A file that cannot
be opened or written turns capture off for the run, with one line on stderr.
Credential-bearing metadata values are replaced with `[REDACTED]`: any key
containing `authorization`, `cookie`, `token`, `secret`, `password`, `passwd`,
`credential`, `signature`, `api-key`, `apikey`, `access-key`, `accesskey`,
`private-key`, `privatekey` or `session`, and any key with an `auth` segment
(split on `-`, `_` and `.`, so `x-auth` matches but `:authority` and `author`
do not). A binary key's `-bin` suffix is ignored, so `authorization-bin` is
redacted too. Matching is case-insensitive. Other metadata is written as
received, so a service's own credential header under another name is not
redacted: treat the file as sensitive.

### `sink`

Rows are posted as `JSONEachRow` to a ClickHouse-HTTP-compatible endpoint
(`POST <endpoint>/?query=INSERT INTO <db>.<table> FORMAT JSONEachRow`).

| Key | Meaning |
|---|---|
| `transport.endpoint` | required, `http(s)://host:port` |
| `transport.database`, `table`, `assertionTable` | target tables; check rows need `assertionTable` and `assertionColumns` together |
| `transport.asyncInsert` | add `async_insert=1&wait_for_async_insert=1` |
| `transport.timeout`, `flushInterval`, `completeAfter`, `staleAfter` | durations (`"5s"`); defaults 30s, 5s, 2s, 1m |
| `transport.retry` | `{max, base, maxDelay}`, exponential; defaults 3, 500ms, 5s |
| `transport.maxInsertRows` | rows per POST (default 10000); the first failed chunk stops the flush and the rest are requeued |
| `buffers.metricMax`, `assertionMax` | in-memory caps (defaults 500000, 100000); overflow is shed and logged |
| `constants` | named strings for `const:` sources |
| `columns`, `assertionColumns` | ordered `[{name, from}]`; see below |
| `correlation` | metric, tag and metadata names the row engine joins on; see below |
| `sendTimeRestamp` | stamp request rows at the send instant instead of the response |
| `checkFilter` | drop check samples recorded against requests `tagFilter` skipped |
| `markers` | progress files; see below |
| `cardinality` | `{maxTimeSeries, exitCode, message, exemptMetrics}`; see below |
| `hold` | hold a pending request row until its joined result arrives; see below |
| `summary` | a one-line run summary file written at stop; see below |

Every key added after the first release (`correlation.verdictMetric`,
`correlation.joinMetrics`, the `correlation.grpc*` keys, `hold`, `summary`,
`cardinality.exemptMetrics`, the column bounds and `omitEmpty`) is optional;
without them rows are byte-for-byte what they were.

#### Columns

Each column's `from` is one source or a fallback list (first non-empty string
wins):

| Source | Value |
|---|---|
| `tag:<key>` | the sample's tag |
| `meta:<key>` | the sample's non-indexed metadata |
| `const:<key>` | `sink.constants[key]` |
| `computed:<name>` | a built-in value |

Request and WebSocket rows (`columns`): `timestamp`, `scenario` (default
`default`), `status` (default `0`), `statusMessage` (`OK` for 2xx/3xx, or 101 on
WebSocket), `errorCount`, `url` (method-prefixed real URL), `requestName`
(method-prefixed name tag, or the metric name on WebSocket rows), `group`, `vus`,
`duration`, `latency`, `connect`, `bytesSent`, `bytesReceived`.

gRPC rows (see [gRPC rows](#grpc-rows)) read the same built-ins plus `protocol`
(empty on request and WebSocket rows, `grpc` or `grpc_stream` on gRPC rows),
`streamsOpened`, `msgsSent` and `msgsReceived` (0 on every other row).
`protocol` requires `correlation.grpcCallMetric` or `grpcStreamMetrics`; the three
counters require `grpcStreamMetrics`.

Request rows can also read `failedVerdict`: `1` when the
`correlation.verdictMetric` sample reported a failure, `0` when it reported
success and `-1` when none arrived (and on WebSocket rows). It requires
`correlation.verdictMetric`.

Check rows (`assertionColumns`): `timestamp`, `parentLabel` and `parentStatus`
(the name/url and status of the same VU's previous request, or its previous gRPC
call when gRPC rows are configured), `failed`.

Numeric and boolean built-ins cannot be part of a fallback list.

A string-sourced column can carry optional bounds:

| Key | Meaning |
|---|---|
| `type` | `"string"` (default) or `"uint"`: parse the value and write it as a JSON number; unparseable or outside `[min, max]` writes `0` |
| `min`, `max` | the `uint` range; `max` is required, `min` defaults to 0 |
| `maxRunes` | truncate a string to that many runes |
| `distinct` | `{limit, overflow, partitionBy, partitions}`: at most `limit` distinct values per process; later new values are written as `overflow`. With `partitionBy` (a source) each value listed in `partitions` has its own budget and every other value shares one. On request rows a value is fixed the first time the row has one |
| `when` | `[{source, equals}]`: all must hold, else the column is empty (`0` for `uint`); without `equals` a condition holds on any non-empty value |
| `joinDefault` | written on a row a join sample reached when the sources give no valid value; requires `correlation.joinMetrics` |

Any column, computed ones included, can set `omitEmpty: true`: the column is
left out of a row whose value is `""`, `0` or `false`. Use it for columns only
some rows carry, such as the gRPC ones, so the other rows stay unchanged.

#### Correlation

| Key | Meaning |
|---|---|
| `requestMetrics` | which of `http_reqs`, `http_req_duration`, `http_req_waiting`, `http_req_blocked`, `http_req_connecting`, `http_req_tls_handshaking` to collect; a row is written once `http_reqs` arrives |
| `urlMetaKey`, `urlLegacyTag` | where the real URL is, when the script's `name` tag replaced k6's `url` tag |
| `bytesIdMetaKey`, `bytesSentMetric`, `bytesReceivedMetric` | per-request byte counters, joined to their request by a metadata id |
| `wsMetrics` | WebSocket metrics written one row per sample |
| `wsSummedMetrics` | WebSocket counters summed per flush and per url/status/scenario |
| `wsErrorMetric`, `wsErrorMetaKey` | a WebSocket error metric whose metadata carries the cause for `statusMessage` |
| `checkMetric` | the check metric (`checks`) |
| `verdictMetric` | a per-request pass/fail metric (e.g. `http_req_failed`), joined to its request by the same key as the phase metrics; feeds `computed:failedVerdict` |
| `joinMetrics` | metrics that never form rows: each sample's metadata is merged into the request row carrying the same `bytesIdMetaKey` id (requires `bytesIdMetaKey`). A sample that finds no row adds its value (1 to 1e6, anything else counts as 1) to the `unjoined` counter |
| `grpcCallMetric` | the metric that forms one gRPC call row per sample (k6: `grpc_req_duration`) |
| `grpcStreamMetrics` | `{streamsOpened, msgsSent, msgsReceived}`: the gRPC stream counters (k6: `grpc_streams`, `grpc_streams_msgs_sent`, `grpc_streams_msgs_received`), each optional |
| `grpcReflectionName` | the row name of a call with no `name`, `service`/`method` or `url` tag (k6's server-reflection call); default `__grpc_reflection_connect__`; requires `grpcCallMetric` |
| `grpcStreamBucket` | the time bucket stream counters are summed in (default `10s`); requires `grpcStreamMetrics` |

#### gRPC rows

Off unless `correlation.grpcCallMetric` or `grpcStreamMetrics` is set; until then
gRPC samples form no rows. Names are matched exactly, so a script's own `grpc_*`
metrics are never gRPC rows.

- **Call rows**: every `grpcCallMetric` sample is one row on arrival. `requestName`
  is the `name` tag, else `/<service>/<method>`, else the `url` tag from its first
  `/`, else `grpcReflectionName`; `url` is the `url` tag as is; `status` is the
  `status` tag, or `NO_STATUS` when absent; `statusMessage` is the gRPC enum name
  for 0 to 16 (`OK` ... `UNAUTHENTICATED`), else the status itself; `errorCount` is
  0 only for status `0`; `duration` is the call time. With `sendTimeRestamp` the
  row is stamped at the send instant (sample time minus duration).
- **The reflection call ending `CANCELLED`** (status `1` on a call named
  `grpcReflectionName`) forms no row, marks no script data and is never a check's
  parent. k6 cancels the reflection stream when `connect()` returns, so that
  status is not a call. Every other reflection status is written, and a named call
  ending `CANCELLED` stays an error.
- **Stream rows**: the stream counters are summed per `grpcStreamBucket`, row
  name, `url`, `scenario`, `group` and every tag and metadata value the columns
  read, until the next flush, into one row each: `protocol` `grpc_stream`, the
  three counters, empty `status` and `statusMessage`, `duration` and `errorCount`
  0, stamped at the first sample.
- gRPC rows leave on every flush, count as pending for the push marker, share the
  `buffers.metricMax` cap (overflow is shed and counted) and mark `scriptData`.
  A finished call becomes its VU's last request for check correlation (label =
  `requestName`, status = `status`).

```json
{
  "correlation": {
    "grpcCallMetric": "grpc_req_duration",
    "grpcStreamMetrics": {"streamsOpened": "grpc_streams", "msgsSent": "grpc_streams_msgs_sent",
                          "msgsReceived": "grpc_streams_msgs_received"}
  },
  "columns": [
    {"name": "protocol", "from": "computed:protocol", "omitEmpty": true},
    {"name": "streamsOpened", "from": "computed:streamsOpened", "omitEmpty": true},
    {"name": "msgsSent", "from": "computed:msgsSent", "omitEmpty": true},
    {"name": "msgsReceived", "from": "computed:msgsReceived", "omitEmpty": true}
  ]
}
```

(Only the keys gRPC adds are shown.) With `omitEmpty`, request and WebSocket
rows carry none of these columns and stay byte-for-byte what they were.

#### Hold

`{pendingMetaKey, pendingValue, max, onExpireMeta}`. A request row whose samples
carry `pendingMetaKey: pendingValue` is held until a join sample reaches it, or
until `max` (default 30s, never more than `transport.staleAfter`) after it was
first seen. On expiry, and at the final flush, `onExpireMeta` is merged into the
row's metadata and `unjoined` is incremented; the late join sample, which carries
the same marker, is then not counted again. Requires `correlation.joinMetrics`.

#### Markers

`{dir, totalRows, scriptData, pushAttempted, iteration, iterationThreshold, dataMetricPrefixes}`.
`totalRows` holds the number of rows delivered. The others are written once with
`1`: `scriptData` on the first sample whose metric is the check metric, a gRPC
row metric or starts with a `dataMetricPrefixes` entry, `pushAttempted` before the first POST, and
`iteration` after `iterationThreshold` (default 3) iterations. Stale markers are
removed at start. An empty name disables that marker.

#### Cardinality guard

When the number of distinct time series (metric plus indexed tags) exceeds
`maxTimeSeries`, the run is stopped through k6's test-run-stop hook with
`exitCode` (default 105) and `message`, in which `{count}` and `{limit}` are
replaced. Buffered rows are still flushed. `maxTimeSeries <= 0` disables it.
Samples of an `exemptMetrics` metric never count toward the limit; the names
are matched exactly.

#### Summary

`{path, keys, static}`. At stop the sink writes one line of `key=value` pairs
joined by `;` to `path` (absolute), even when the final flush fails. Only the
configured keys are written, in this order:

| `keys.*` | Value |
|---|---|
| `cardinalityLimitHit` | `1` when the cardinality guard stopped the run |
| `assertionsDropped` | check rows that will never be delivered: shed on overflow or requeue, or still buffered after the final flush |
| `seen` | `{<key>: <metric>}`, by key: `1` once a sample of the metric arrived. A seen metric never becomes a row |
| `unjoined` | join samples that found no row plus held rows that expired; requires `correlation.joinMetrics` |

`static` pairs follow, by key. Keys match `[A-Za-z0-9_]+`. The file is removed
at start and replaced (never written through a symlink) at stop.

#### Example: joining a separately reported result

A script records each request with a `reqId` metadata id and, for requests whose
result is reported later, `pending: "1"`. It reports the result as a sample of
`op_result` carrying the same `reqId` and a `state`, and once per VU a `calls_seen`
sample.

```json
{
  "correlation": {
    "bytesIdMetaKey": "reqId",
    "verdictMetric": "http_req_failed",
    "joinMetrics": ["op_result"]
  },
  "hold": {"pendingMetaKey": "pending", "pendingValue": "1", "max": "30s", "onExpireMeta": {"state": "3"}},
  "cardinality": {"maxTimeSeries": 10000, "exemptMetrics": ["op_result", "calls_seen"]},
  "columns": [
    {"name": "failed", "from": "computed:failedVerdict"},
    {"name": "op", "from": "meta:op", "maxRunes": 200, "distinct": {"limit": 500, "overflow": "~other"}},
    {"name": "state", "from": "meta:state", "type": "uint", "min": 1, "max": 3, "joinDefault": "3"},
    {"name": "code", "from": "meta:code", "maxRunes": 80,
      "when": [{"source": "meta:state", "equals": "2"}],
      "distinct": {"limit": 100, "overflow": "~other", "partitionBy": "meta:codeSource", "partitions": ["2"]}}
  ],
  "summary": {
    "path": "/var/run/k6/summary",
    "keys": {"cardinalityLimitHit": "limitHit", "assertionsDropped": "checksDropped",
             "unjoined": "unjoined", "seen": {"callsSeen": "calls_seen"}},
    "static": {"sampleRate": "1"}
  }
}
```

(Only the keys this section adds are shown; `columns` would also list the usual
ones.) The summary then reads, for example,
`limitHit=0;checksDropped=0;callsSeen=1;unjoined=0;sampleRate=1`.

## Building k6 with the bundled extensions

`extensions.json` lists the k6 version (`k6Version`), the k6 patches
(`k6Patches`), this module (`repoPath: "."`) and the third-party extensions
bundled with it, each pinned to one version.
`build.sh` turns it into a static binary with
[xk6](https://github.com/grafana/xk6) (needs Go, xk6 and jq):

```sh
GOOS=linux GOARCH=amd64 ./build.sh --output dist/k6-linux-amd64
scripts/release-gate.sh --binary dist/k6-linux-amd64 --arch amd64
```

`scripts/release-gate.sh` reads the binary's Go build information
(`go version -m`) and fails unless it is linux/`<arch>` with CGO off, links
`go.k6.io/k6/v2` at `k6Version` (replaced by exactly the patched copy when
`k6Patches` is set), links every pinned extension at exactly its version (not
replaced) and this module, and links no other xk6 module than the ones k6
itself requires.

### k6 patches

`k6Patches` lists patch files under `patches/`. `build.sh` downloads the pinned
k6 source through the Go module proxy, copies it to
`/tmp/xk6-load-toolkit/k6-<version>-patched` (a fixed path, because the
directory is recorded in the binary's build info), applies each patch with
`git apply`, and builds with `--replace go.k6.io/k6/v2=<that directory>`. A patch
that no longer applies fails the build, and so does a binary not linked against
the patched copy. Bumping `k6Version` means re-checking every patch.

| Patch | Why |
|---|---|
| `k6-grpc-deadline.patch` | stock k6 drops the `grpc_req_duration` sample of a call that ends with `DEADLINE_EXCEEDED` (the deadline cancels the context the sample is pushed with); the patch pushes it against the VU context, so timed-out calls are counted |
| `k6-grpc-capture.patch` | adds `lib/netext/grpccapture`: a hook an extension registers to observe every gRPC call's stats (used by `grpcCapture`) and a pacer called with the method name before each unary call and stream open (used by `throughput`) |

The hooks live in k6's gRPC client rather than in a JavaScript wrapper around
`k6/net/grpc`, because a wrapper only sees calls made through the module's
default export: a script that writes `import { Client } from "k6/net/grpc"`,
`import { Client as C } ...` or `import * as grpc ...` bypasses it, and a wrapper
cannot recover the samples k6 drops for timed-out calls.

The Go code that uses the hooks (`internal/grpccapture/hook.go`,
`internal/throughput/grpc_hook.go`) builds only against the patched k6, with
`-tags k6patched`, which `build.sh` passes to xk6 (with xk6's default
`-trimpath` and `-ldflags=-s -w`). Without the tag it compiles to no-ops, so a
plain `go test ./...` runs against stock k6.

## Distribution

This repository publishes no binaries. A consumer builds k6 from a commit of this
repository with `build.sh` and runs `scripts/release-gate.sh` on each binary
before using it. Every commit on `main` is tagged `vX.Y.Z` by
`.github/workflows/tag-main.yml` (`scripts/tag-release.sh`), so a build of `main`
can name its source by tag. [SOURCE.md](SOURCE.md) is the corresponding source for such a
binary: every linked component at its exact version, the toolchain, and the steps
to rebuild it. To inspect a built binary:

```sh
go version -m dist/k6-linux-amd64     # module list and versions
scripts/release-gate.sh --binary dist/k6-linux-amd64 --arch amd64 --manifest extensions.json
```

`scripts/toolkit-tree-hash.sh <dir>` prints a hash of the compiled files
(`*.go`, `go.mod`, `go.sum`), for consumers that keep a copy of the source.

## Package layout

```
register.go            the only root file: init() registers the output and the two JS
                       modules with k6 and connects the gRPC hooks; the package exports
                       nothing
patches/               the k6 patches build.sh applies
internal/config/       reads the document at init, applies env.unset, strict decode,
                       composes the capability sections and validates each one
internal/sink/         the output: buffers, columns, cardinality guard, markers
internal/throughput/   the limiter, the schedule and their JS module; testdata/ holds
                       the schedule fixtures and their generator
internal/grpccapture/  the gRPC call capture and its k6-hook adapter (hook.go)
internal/tag-filter/   the tag filter, its JS module and the check-sample policy
                       (package tagfilter: Go package names cannot contain '-',
                       so importers use `tagfilter "…/internal/tag-filter"`)
internal/testutil/     fixtures shared by more than one package's tests
```

Dependencies flow one way: the root package imports `internal/config` and the
capability packages, `internal/config` imports the capability packages, and no
capability package imports `internal/config` or another capability. The sink
receives the tag filter's check-sample policy through its own `CheckFilter`
interface; the root package hands it over.

### Adding a capability

1. Add `internal/<name>/` (a hyphenated directory is fine; the package name
   inside is the same name without hyphens) with its own `Config` type (with JSON tags), a
   `Validate() error` method that returns errors prefixed with the section name,
   the code, and its tests (fixtures in `internal/<name>/testdata/`).
2. Add one field for the section to `Config` in `internal/config/config.go`, and
   call its `Validate()` from `Config.Validate` there. Add an accessor like
   `config.Throughput()` if the capability reads its section after init.
3. Add one line to `init()` in `register.go` that registers it with k6, and add
   its section to the configuration reference above.

## Tests

```sh
go test ./...                     # unit tests, against stock k6
scripts/release-gate_test.sh
GOOS=linux GOARCH=amd64 ./build.sh --output dist/k6 && \
  scripts/release-gate.sh --binary dist/k6 --arch amd64   # compiles the hooked code
```

## License

AGPL-3.0, the same license as k6. See [LICENSE](LICENSE).
