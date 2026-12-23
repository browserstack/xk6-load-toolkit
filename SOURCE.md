# Corresponding Source for the k6 binary

The k6 binary built from this repository is not made from this repository's code
alone. It links k6 itself, this module, and fifteen third-party extensions, and
it is compiled by xk6 with a specific Go toolchain. This file lists every one of
those inputs, at the exact version, and the recipe that turns them into the
binary, so that anyone who receives the binary can rebuild it.

## Which version of this file applies to a binary

Every version pin below lives in this repository (`extensions.json`, this file,
`.github/workflows/ci.yml`), so the version of this file **at the commit a binary
was built from** is the source listing for that binary.

Every commit on `main` gets a release tag, `vX.Y.Z`
(`.github/workflows/tag-main.yml`), and a GitHub release
(`.github/workflows/release.yml`). The tag names a source and its reference
build. Any build of that tag's commit with the pins below, checked out to the
same directory (`toolkitDir`), is byte-identical to the reference build, so its
`sha256` equals the one the release records. A binary's builder states which tag
it was built from, and which directory, for that check to apply.

People who use the binary over a network never receive it, so each release
publishes what would otherwise only be readable from the binary. For each
architecture (`amd64`, `arm64`), the release attaches the output of the reference
build ([`builder.Dockerfile`](builder.Dockerfile)) of that tag:

| Asset | Contents |
|---|---|
| `build-info-<arch>.json` | `tag`, `commit`, `toolkitDir` (the directory the build checked this repository out to), `k6Version`, `arch`, and the binary's `sha256` |
| `go-version-m-<arch>.txt` | `go version -m` of the binary: the Go toolchain, the build settings, and every linked module with its version and `h1:` checksum |
| `SHA256SUMS` | The checksums of the files above |

Releases: <https://github.com/browserstack/xk6-load-toolkit/releases>. For tag
`<tag>`, read this file at
`https://github.com/browserstack/xk6-load-toolkit/blob/<tag>/SOURCE.md` and the
assets at `https://github.com/browserstack/xk6-load-toolkit/releases/tag/<tag>`.

## Linked components

### k6 and this module

| Component | Go module | Version | Commit | Licence | Source |
|---|---|---|---|---|---|
| k6 | `go.k6.io/k6/v2` | v2.2.0 | `00a9a1b7f552d6bb4337278b10ae25aac0f4e666` | AGPL-3.0 | <https://github.com/grafana/k6/tree/v2.2.0>, with the patches below |
| xk6-load-toolkit | `github.com/browserstack/xk6-load-toolkit` | the release tag, `vX.Y.Z` | the `commit` in the release's `build-info-<arch>.json` | AGPL-3.0 | <https://github.com/browserstack/xk6-load-toolkit/tree/<tag>> |

### k6 patches (`k6Patches` in `extensions.json`)

The binary links k6 with these patches applied, in this order, by `build.sh`
(`git apply` on the pinned k6 source, then `xk6 build --replace`). Both files
are in this repository, so the patched k6 source is the k6 commit above plus
these files.

| Patch | What it changes |
|---|---|
| [`patches/k6-grpc-deadline.patch`](patches/k6-grpc-deadline.patch) | Pushes a finished gRPC call's `grpc_req_duration` sample against the VU context instead of the call's own, so calls that end with `DEADLINE_EXCEEDED` are recorded (stock k6 drops them, because the deadline cancels the call's context). |
| [`patches/k6-grpc-capture.patch`](patches/k6-grpc-capture.patch) | Adds the `lib/netext/grpccapture` package: a hook an extension can register to observe every gRPC call's stats (used by the `grpcCapture` capability) and a pacer called with the method name before each unary call and stream open (used by the throughput limiter). A pacer error that is the call's context ending fails that call; any other pacer error aborts the test run through k6's test-run context (exit code 104). With nothing registered each call pays one atomic load. The patch carries its own test (`internal/lib/netext/grpcext/pace_test.go`). |

### Third-party extensions (15, pinned in `extensions.json`)

| Extension | Go module | Version | Commit | Licence | Source |
|---|---|---|---|---|---|
| dns | `github.com/grafana/xk6-dns` | v1.2.0 | `3c1e5d1f1c6f98e51ad6a4a8da32d52437286d2f` | AGPL-3.0 | <https://github.com/grafana/xk6-dns/tree/v1.2.0> |
| faker | `github.com/grafana/xk6-faker` | v0.5.3 | `4bee0e8e1a580bb1ffa5d4c04956bc92aaa023bd` | AGPL-3.0 | <https://github.com/grafana/xk6-faker/tree/v0.5.3> |
| icmp | `github.com/grafana/xk6-icmp` | v0.3.3 | `e3261d10b5607084855728c3a2edb35992b257b6` | AGPL-3.0 | <https://github.com/grafana/xk6-icmp/tree/v0.3.3> |
| mqtt | `github.com/grafana/xk6-mqtt` | v0.3.2 | `00e66fb3dba37fce52d8d0e9ade66d4fb68c9ee3` | AGPL-3.0 | <https://github.com/grafana/xk6-mqtt/tree/v0.3.2> |
| redis | `github.com/grafana/xk6-redis` | v0.4.3 | `273f36deae0534bb7e65aea5c323ecc1ad5f6716` | Apache-2.0 | <https://github.com/grafana/xk6-redis/tree/v0.4.3> |
| client-prometheus-remote | `github.com/grafana/xk6-client-prometheus-remote` | v0.5.3 | `b2a97ac06a4a3c134e7f5b8ab64085df5d8c8049` | Apache-2.0 | <https://github.com/grafana/xk6-client-prometheus-remote/tree/v0.5.3> |
| sql | `github.com/grafana/xk6-sql` | v1.2.2 | `0b0d08de5972ce71bd1984b5f36facfccd8a2254` | Apache-2.0 | <https://github.com/grafana/xk6-sql/tree/v1.2.2> |
| sql-driver-azuresql | `github.com/grafana/xk6-sql-driver-azuresql` | v0.3.1 | `b800867496c4f9f982e9cf86ee820104b65642b3` | AGPL-3.0 | <https://github.com/grafana/xk6-sql-driver-azuresql/tree/v0.3.1> |
| sql-driver-clickhouse | `github.com/grafana/xk6-sql-driver-clickhouse` | v0.3.1 | `8b6f8872cd66356d0496a4d1777304fcad957984` | AGPL-3.0 | <https://github.com/grafana/xk6-sql-driver-clickhouse/tree/v0.3.1> |
| sql-driver-mysql | `github.com/grafana/xk6-sql-driver-mysql` | v0.4.1 | `d7d49e091c552e76f7db812e2cd8487ccd6cb0ed` | AGPL-3.0 | <https://github.com/grafana/xk6-sql-driver-mysql/tree/v0.4.1> |
| sql-driver-postgres | `github.com/grafana/xk6-sql-driver-postgres` | v0.3.1 | `321ca22613bc81cdaa26bab22d63c0094425768f` | AGPL-3.0 | <https://github.com/grafana/xk6-sql-driver-postgres/tree/v0.3.1> |
| sql-driver-sqlserver | `github.com/grafana/xk6-sql-driver-sqlserver` | v0.3.1 | `6a489dc7acf2d6b27e8cb6e7c1f1b700084f82ef` | AGPL-3.0 | <https://github.com/grafana/xk6-sql-driver-sqlserver/tree/v0.3.1> |
| tcp | `github.com/grafana/xk6-tcp` | v0.3.1 | `5cc4495c5150c9e332cf0d219b8cf4219e41d364` | AGPL-3.0 | <https://github.com/grafana/xk6-tcp/tree/v0.3.1> |
| tls | `github.com/grafana/xk6-tls` | v0.3.1 | `3560b8d8e0750aa06b5c25aebc647c25b1c8be10` | AGPL-3.0 | <https://github.com/grafana/xk6-tls/tree/v0.3.1> |
| client-tracing | `github.com/grafana/xk6-client-tracing` | v0.0.10 | `e7c578899134dd231e0f61360a3d8d6a0a5575e4` | AGPL-3.0 | <https://github.com/grafana/xk6-client-tracing/tree/v0.0.10> |

Twelve of the fifteen extensions are AGPL-3.0; redis, client-prometheus-remote
and sql are Apache-2.0. Licences were read from each repository at the pinned
version.

### Transitive Go modules

Every other module linked into the binary is resolved by Go's minimal version
selection from the `go.mod` files of the components above, so it is fixed by
them. The binary records the full list with versions and checksums, and each
release publishes it as `go-version-m-<arch>.txt` (the output of
`go version -m k6`).

This module also sets a floor for a few modules it does not use itself, so that
a security fix reaches the binary before the pinned extension that links the
module has a release requiring it. The floors are the blank imports in
[`internal/depfloor`](internal/depfloor/depfloor.go), each with the advisory it
answers, and their versions are in `go.mod`:

| Module | Floor | Linked by |
|---|---|---|
| `go.opentelemetry.io/collector/config/configgrpc` | v1.71.0 | xk6-client-tracing v0.0.10 (which requires v0.153.0) |
| `go.opentelemetry.io/collector/config/confighttp` | v1.71.0 | xk6-client-tracing v0.0.10 (which requires v0.153.0) |
| `google.golang.org/grpc` | v1.85.0 | k6 v2.2.0 (which requires v1.83.0); raised by the two floors above |
| `golang.org/x/net` | v0.64.0 | k6 v2.2.0 (which requires v0.57.0) and most extensions |

Each listed module's source is available from the Go module proxy at that
version (`https://proxy.golang.org/<module>/@v/<version>.zip`) and is under its
own licence.

## Build tools

| Tool | Version | Licence | Source |
|---|---|---|---|
| Go toolchain | go1.26.11, image `golang:1.26.11-bookworm@sha256:dc40a13b61304647ed7e5d581d246b86413dfc29d63c6d018310feb93cd98fc0` | BSD-3-Clause | <https://go.dev/dl/> |
| xk6 | v1.4.12 (`go.k6.io/xk6`, commit `3b5a796179b8f5e714fe25d9806e6ab44ea75e50`) | Apache-2.0 | <https://github.com/grafana/xk6/tree/v1.4.12> |
| git, jq, bash | from the Go image's Debian bookworm packages | various | <https://packages.debian.org/bookworm/> |

Build settings, which `go version -m` also records: `GOOS=linux`,
`GOARCH=amd64` (with `GOAMD64=v1`) or `GOARCH=arm64`, `CGO_ENABLED=0`,
`-trimpath`.

## Build scripts and manifest

All in this repository at the same commit:

| File | Role |
|---|---|
| [`extensions.json`](extensions.json) | The manifest: the k6 version, the k6 patches and every extension with its pinned version. |
| [`build.sh`](build.sh) | Applies the k6 patches to a copy of the pinned k6 source at `/tmp/xk6-load-toolkit/k6-<version>-patched`, turns the manifest into `xk6 build --k6-version … --with <module>@<version> … --replace go.k6.io/k6/v2=<that directory> --build-flags -trimpath --build-flags "-ldflags=-s -w" --build-flags -tags=k6patched,k6patchset_<hash>` (the hash of `k6Version` and the patch files, [`scripts/k6-patch-set-hash.sh`](scripts/k6-patch-set-hash.sh)) and runs it with CGO off. |
| [`patches/`](patches) | The k6 patches listed above. |
| [`scripts/release-gate.sh`](scripts/release-gate.sh) | Reads the binary's `go version -m` output and fails unless every pin above is linked at exactly its version, and k6 is replaced by exactly the patched copy, built from exactly the manifest's patches (the `k6patchset_<hash>` tag), and every security floor set by `internal/depfloor` holds. |
| [`builder.Dockerfile`](builder.Dockerfile) | The reference build: the pinned Go image and xk6, the checkout of a given commit into a given directory, `build.sh`, the release gate, and the `build-info-<arch>.json` and `go-version-m-<arch>.txt` records. |
| [`.github/workflows/release.yml`](.github/workflows/release.yml) | Runs `builder.Dockerfile` for both architectures at each release tag and attaches its records to the GitHub release. |
| This file | The toolchain pins and the component list. |

## Rebuilding the exact binary

1. From the release of the tag, download `build-info-<arch>.json` and
   `go-version-m-<arch>.txt`. Note its `commit`, `toolkitDir` and `sha256`.
   `toolkitDir` matters: Go records the directory this repository was checked
   out to in the binary (the `=>` line under `xk6-load-toolkit` in
   `go-version-m-<arch>.txt`), so it is part of the binary's contents.
2. Build with [`builder.Dockerfile`](builder.Dockerfile) at that tag, passing
   those values:

   ```sh
   docker build -f builder.Dockerfile --target release-assets \
     --build-arg TOOLKIT_COMMIT=<commit> \
     --build-arg TOOLKIT_DIR=<toolkitDir> \
     --build-arg TOOLKIT_TAG=<tag> \
     --build-arg ARCH=<arch> \
     --output type=local,dest=rebuild "$(mktemp -d)"
   ```

   The stage clones this repository itself, so the build context is an empty
   directory. `TOOLKIT_TAG` only fills the `tag` field, so the rebuilt
   `build-info-<arch>.json` reads the same as the release's.

3. Compare. The `sha256` in `rebuild/build-info-<arch>.json` should equal the
   release's, and `rebuild/go-version-m-<arch>.txt` should match the release's
   line for line. If the hashes differ, the `go version -m` diff names the input
   that differs. To keep the binary itself, build `--target k6-builder` and copy
   `/out/k6` out of that image.

## Keeping this file current

A change to `extensions.json`, to a file in `patches/`, to the Go image or
`go-version`, or to the xk6 version must update this file in the same commit, so
that this file at any commit describes the binaries built from that commit.
`builder.Dockerfile` carries the same Go image and xk6 pins;
`scripts/check-source-md.sh` fails when any of them disagree.
