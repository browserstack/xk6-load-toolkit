# xk6-load-toolkit

A [k6](https://github.com/grafana/k6) extension with independent,
configuration-driven capabilities:

| Capability | Registered as | Config section |
|---|---|---|
| Row sink | output `load-toolkit-sink` | `sink` |
| Request-rate limiter | JS module `k6/x/load-toolkit/throughput` | `throughput` |
| Tag filter | JS module `k6/x/load-toolkit/tagfilter` | `tagFilter` |
| Failure flag | JS module `k6/x/load-toolkit/failure` | `sink.records` |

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
sink, never runs unthrottled or loops through failed calls. gRPC pacing needs a
k6 built with the [k6 patches](#k6-patches): on a stock build the section still
paces HTTP requests made through the module, and one warning on stderr says that
gRPC calls are not paced.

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
With a `schedule`, a gRPC call made after the schedule's window has ended (in
`teardown()`, or during k6's graceful stop or ramp-down) is paced at the
schedule's tail rate, at most that many calls in any one second: the last
non-zero rate the schedule reaches (the last stage's end rate, or, when the
schedule ramps down to 0, the rate that ramp-down started from), never more than
`peakRps`. The schedule's own rate is 0 there, so waiting for it would only run
the call into its deadline. This is the one exception to the schedule's ceiling,
and it is gRPC only: an HTTP request through the throughput module past the
window is never granted and waits until its context ends, so `teardown()` runs
its gRPC calls (paced) but not its paced HTTP requests. A call already waiting
when the window ends moves to the tail rate, and an HTTP request waiting past
the window does not hold gRPC calls behind it. Calls before `t0Ms` wait for the
window to open.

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
whatever way the script imports `k6/net/grpc`. On a k6 built without the patches
(a plain `xk6 build --with github.com/browserstack/xk6-load-toolkit`) the section
fails validation, so the run does not start, rather than being accepted and
recording nothing.

| Key | Meaning |
|---|---|
| `file` | required: a file the caller created; samples are appended (never created, never opened through a symlink, refused unless it is a regular file) |
| `totalVUs` | the VU ids (1..totalVUs) capturing VUs are chosen from (default 1) |
| `vuSeed` | seed of the shuffle that picks the capturing VUs (its low 32 bits are used) |
| `maxCapturingVUs` | how many VUs capture; absent means every VU (no cap); >= 1 when set |
| `maxSuccess` | distinct successful calls kept (default 10; 0 keeps none) |
| `maxErrors` | distinct failing calls kept (default 10; 0 keeps none) |
| `maxErrorsPerScenario` | failing calls kept per scenario; absent means no per-scenario cap (`maxErrors` still applies); >= 1 when set |
| `exclude` | `[{ "pattern": "...", "regex": false }]`: OK calls never kept, matched on the call name or full method with one leading `/` trimmed; a regex rule uses Go RE2 syntax, and one that does not compile is skipped with a warning on stderr naming the rule (`grpcCapture.exclude[<i>]`); the run goes on and keeps the calls it would have dropped |
| `redactKeys` | extra metadata keys and message fields whose values are replaced with `[REDACTED]`; matched whole, ignoring case, `-`, `_` and `.`, so `card_number` also matches protojson's `cardNumber`; a `-bin` suffix is ignored |
| `allowKeys` | metadata keys and message fields the built-in credential list would mask that are kept instead (`pageToken`, `sessionId`, a plain `key` field), matched like `redactKeys`; every other built-in match stays masked and the value patterns still apply; a key containing `authorization`, `cookie`, `password`, `passwd`, `secret`, `credential`, `private-key` or `api-key` (ignoring case, `-`, `_` and `.`) is refused (validation fails), so `client_secret` and `x-goog-api-key` cannot be kept while `pageToken` can, and a key may not be in both `allowKeys` and `redactKeys`. An entry is matched at every message depth, is a no-op when it names no built-in match, and is ignored when `redactBuiltinKeys` is `false` |
| `redactBuiltinKeys` | apply the built-in credential key list below (default `true`); `false` turns the whole list off, `authorization` and `cookie` included, leaving `redactKeys` and the value patterns, so those credentials are written raw unless one of the patterns matches them; prefer `allowKeys` to keep named fields |
| `captureMessages` | record request and response message bodies (default `true`); `false` keeps metadata, status and error text only |

Absent and `null` mean the default for every optional key; an explicit `0` is
never read as "unset". A caller that needs particular caps should set
`maxCapturingVUs`, `maxSuccess`, `maxErrors` and `maxErrorsPerScenario`
explicitly rather than rely on the defaults.

Capture adds work to every gRPC call a capturing VU makes until `maxSuccess`
and `maxErrors` are both reached: one small allocation to track the call and a
copy of its request headers, response headers and trailers. Calls from other
VUs, and every call after both caps are full, skip it. With the default (every
VU captures) that cost lands on all VUs at the start of the run, so set
`maxCapturingVUs` on high-throughput tests.

The capturing VUs are the first `min(totalVUs, maxCapturingVUs)` ids of a seeded
Fisher-Yates shuffle of `1..totalVUs`. This algorithm is part of the extension's
stable behaviour (unit tests pin it with fixed vectors), so a caller can compute
the same set:

```
ids = [1..n]; s = vuSeed mod 2^32
for i = n-1 down to 1:
  s = (1664525 * s + 1013904223) mod 2^32
  j = s mod (i + 1); swap ids[i], ids[j]
capturing = ids[0 : min(n, maxCapturingVUs)]
```

One sample is kept per (scenario, call name, status code). Messages are
protojson, cut at 64 KB; each metadata map is cut at 16 KB; `truncated` is true
when any of them was cut. A `-bin` metadata value is binary and is written
base64-encoded (standard alphabet, padded). A file that cannot be opened or
written turns capture off for the run, with one line on stderr.

Redaction replaces values with `[REDACTED]`:

- **By key**, in metadata and in message fields (protojson names, so at any
  depth): any key containing `authorization`, `cookie`, `token`, `secret`,
  `password`, `passwd`, `credential`, `signature`, `api-key`, `apikey`,
  `access-key`, `accesskey`, `private-key`, `privatekey`, `session`, `jwt`,
  `ocp-apim-subscription-key` or `x-functions-key`; any key ending in `-key` or
  `_key`; any key with an `auth` or `key` segment (split on `-`, `_` and `.`, so
  `x-auth` matches but `:authority` and `author` do not), except the
  `allowKeys` entries, and none of them when `redactBuiltinKeys` is `false`; and
  every `redactKeys` entry. A binary key's
  `-bin` suffix is ignored. Matching is case-insensitive.
- **By value**, in metadata values, message string values and status error text:
  a `Bearer <credential>` (the credential is replaced, the scheme kept; it must
  look like a token, 20+ characters or 8+ with a digit or one of `-._~+/`, so
  "the bearer of bad news" is left alone), a
  `Basic <credential>` that decodes to `user:password`, and any JWT-shaped string
  (`eyJ….….…`).

A message is re-encoded as compact JSON with its fields in sorted order. No list
can know every service's secrets, so treat the file as sensitive and review it
before it leaves the machine.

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
| `records` | failed-check and request lines and the passed-check count in a file, and the failure flag; see below |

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

`statusMessageWithError` is `statusMessage`, except on a failed HTTP request that
carries k6's `error_code` or `error` tag: it is then `error_code=<code> <text>`
on one line (code `0` when only the text is set), at most 256 characters, with URL
credentials, query strings, fragments, bearer and basic credentials and JWTs removed.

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
| `grpcMissingStatus` | the `status` (and `statusMessage`) of a call recorded without a `status` tag; default `NO_STATUS`; requires `grpcCallMetric` |
| `grpcStreamBucket` | the time bucket stream counters are summed in (default `10s`); requires `grpcStreamMetrics` |

#### gRPC rows

Off unless `correlation.grpcCallMetric` or `grpcStreamMetrics` is set; until then
gRPC samples form no rows. Names are matched exactly, so a script's own `grpc_*`
metrics are never gRPC rows.

- **Call rows**: every `grpcCallMetric` sample is one row on arrival. `requestName`
  is the `name` tag, else `/<service>/<method>`, else the `url` tag from its first
  `/`, else `grpcReflectionName`; `url` is the `url` tag as is; `status` is the
  `status` tag, or `grpcMissingStatus` when absent; `statusMessage` is the gRPC enum name
  for 0 to 16 (`OK` ... `UNAUTHENTICATED`), else the status itself; `errorCount` is
  0 only for status `0`; `duration` is the call time. With `sendTimeRestamp` the
  row is stamped at the send instant (sample time minus duration).
- **The reflection call ending `CANCELLED`** (status `1` on a call named
  `grpcReflectionName`) forms no row, marks no script data and is never a check's
  parent. k6 cancels the reflection stream when `connect()` returns, so that
  status is not a call. Every other reflection status is written, and a named call
  ending `CANCELLED` stays an error.
- **System tags that name no call**: when the run disables every system tag a
  call name comes from (`name`, `url`, and `method` or `service`), no call can be
  told apart from the reflection call. Every call is then named
  `__grpc_unnamed__` and none is dropped, so a real call's `CANCELLED` is kept as
  an error (the reflection call's `CANCELLED` is then written too).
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

#### Records and the failure flag

`records` needs `path`, `failureFlag` or both. Without the
section nothing is written and the flag is never raised.

- `path`: a file replaced at start (never appended to or written through a
  symlink) and flushed with each batch. One line per failed check and per
  request, `<UTC time, three fractional digits> <LEVEL> <message>`:
  `ERROR check failed: <name>` for a `checks` sample of 0 that passes the
  check filter, `ERROR request failed: <METHOD> <url> <status>` for an
  `http_req_failed` sample of 1, and
  `DEBUG <METHOD> <url> <status> <ms>ms` for each `http_req_duration` sample,
  with credentials, fragment and query values removed (`?a=1&b=2` becomes `?a&b`; a part with no `=` is dropped).
  Newlines in a check name become spaces. Passed checks get no line of their
  own: `INFO checks passed: <n>` carries the running count of `checks` samples
  of 1 that pass the check filter, written at each flush where it rose and once
  more at stop, so the last such line holds the run's total. Count lines carry
  the time they are written; every other line carries its sample's time.
- `maxBytes` (with `path`): a bound on the file, `0` or absent for none. Request
  lines stop at half of it, so failures always have room, and failure lines stop
  at all of it. One `WARN` line says that later lines are missing. Count lines go
  on, one per flush, and the failure flag still works.
- `failureFlag`: raises a process-wide flag when a `checks` sample of 0 or an
  `http_req_failed` sample of 1 reaches the sink. The flag is raised as the
  sample is delivered to the output, not at the next flush. With `path` set, the
  failure line that raises it is written and flushed to the file first, so a
  reader that sees anything the flag caused can already read that line. Read it
  from any VU:

```js
import { failed } from 'k6/x/load-toolkit/failure';
if (failed()) { /* the engine has seen a failure */ }
```

`failed()` is `false` until then and never goes back to `false` during a run.

- `failureMarker` (with `failureFlag`): a file path shared by every k6 process
  on the host. The first failure creates it (after the failure line is flushed
  to `path`), and `failed()` also turns `true` once any process has created it,
  checked at most every 250 ms. The file is never removed or followed through a
  symlink; start each run with it absent.

## Building k6 with the bundled extensions

`extensions.json` lists the k6 version (`k6Version`), the k6 patches
(`k6Patches`), this module (`repoPath: "."`) and the third-party extensions
bundled with it, each pinned to one version.
`build.sh` turns it into a static binary with
[xk6](https://github.com/grafana/xk6) (needs Go, xk6 and jq):

```sh
export GOTOOLCHAIN="$(awk '$1 == "toolchain" { print $2 }' go.mod)"
GOOS=linux GOARCH=amd64 ./build.sh --output dist/k6-linux-amd64
scripts/release-gate.sh --binary dist/k6-linux-amd64 --arch amd64
```

`scripts/release-gate.sh` reads the binary's Go build information
(`go version -m`) and fails unless it is linux/`<arch>` with CGO off, links
`go.k6.io/k6/v2` at `k6Version` (replaced by exactly the patched copy when
`k6Patches` is set, and built with the `k6patchset_<hash>` tag of exactly the
manifest's patches, below), links every pinned extension at exactly its version (not
replaced) and this module, links no other xk6 module than the ones k6 itself
requires, links each module in its `FLOORS` list at or above the security floor
that `internal/depfloor` sets, and was compiled by the Go named on the
`toolchain` line of `go.mod`. The exported `GOTOOLCHAIN` above makes `build.sh`,
xk6 and every go command they run use that Go, downloading it when the
installed one is older.

### k6 patches

`k6Patches` lists patch files under `patches/`. `build.sh` downloads the pinned
k6 source through the Go module proxy, copies it to
`/tmp/xk6-load-toolkit/k6-<version>-patched` (a fixed path, because the
directory is recorded in the binary's build info; `/tmp/xk6-load-toolkit` must
be a directory owned by the building user, not a symlink, and is kept at mode
0700, so one user per host builds patched k6; concurrent builds take turns on a
kernel lock in it (`flock`, or `/usr/bin/lockf` on macOS), released when a
build exits however it ends; `scripts/patched-k6-dir.sh` is the one
definition of the path), applies each patch with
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
`-trimpath` and `-ldflags=-s -w`). It also passes `k6patchset_<hash>`, a tag no
file uses: `scripts/k6-patch-set-hash.sh` hashes `k6Version` and the patch files
in manifest order, and the tag records that hash in the build info, so the
release gate can tell which patches the fixed directory held when the binary
was built. The gate checks that tag, not the compiled code: it shows the binary
was built by `build.sh` from the manifest's patches, and a hand build that passes
the same tag would also pass. Without the tag it compiles to stubs, so a
plain `go test ./...` runs against stock k6, and so does a plain `xk6 build`:
such a binary rejects a `grpcCapture` section at startup and warns on stderr
that a `throughput` section does not pace gRPC calls.

Each patch starts with a header (text before the first `diff`, which `git apply`
ignores) recording that BrowserStack modified the k6 files it changes, and when.
`NOTICE` says the same for the built binaries.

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
GOOS=windows go build ./...       # the extension must build on every xk6 target
scripts/release-gate_test.sh
GOOS=linux GOARCH=amd64 ./build.sh --output dist/k6 && \
  scripts/release-gate.sh --binary dist/k6 --arch amd64   # compiles the hooked code
```

`go mod tidy` reads every build tag, including `k6patched`, whose hook files
import `go.k6.io/k6/v2/lib/netext/grpccapture`: that package exists only in the
patched k6, so plain `go mod tidy` stops with "no required module provides
package". Use `go mod tidy -e`, which reports that one import and tidies the
rest; CI checks that it leaves `go.mod` and `go.sum` unchanged.

## License

AGPL-3.0, the same license as k6. See [LICENSE](LICENSE).
