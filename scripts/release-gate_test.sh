#!/usr/bin/env bash
# Tests for release-gate.sh against a recorded `go version -m` output
# (testdata/buildinfo-amd64.txt, a linux/amd64 build of extensions.json).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
GATE="$HERE/release-gate.sh"
INFO="$HERE/testdata/buildinfo-amd64.txt"
GOMOD="$HERE/testdata/k6-v2.2.0.mod"
MANIFEST="$HERE/../extensions.json"
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
failures=0

expect() { # expect <pass|fail> <name> <gate args...>
  local want="$1" name="$2"; shift 2
  if out="$(bash "$GATE" --k6-gomod "$GOMOD" "$@" 2>&1)"; then got=pass; else got=fail; fi
  if [[ "$got" == "$want" ]]; then echo "ok   $name"; else echo "FAIL $name (got $got)"; echo "$out"; failures=$((failures + 1)); fi
}
edit() { perl -pe "$1" "$INFO" > "$tmp/info.txt"; echo "$tmp/info.txt"; }
manifest() { jq "$1" "$MANIFEST" > "$tmp/manifest.json"; echo "$tmp/manifest.json"; }

expect pass "recorded build matches the manifest" --buildinfo "$INFO" --arch amd64
PATCHED='/tmp/xk6-load-toolkit/k6-v2.2.0-patched'
expect fail "k6Patches declared but k6 not replaced" \
  --buildinfo "$(edit 's|^(\tdep\tgo.k6.io/k6/v2\t.*)\n\t=>\t[^\n]*$|$1|; $_ = "" if m|^\t=>\t/tmp/xk6-load-toolkit/|')" --arch amd64
expect fail "k6Patches declared but built without -tags k6patched" \
  --buildinfo "$(edit '$_ = "" if m|^\tbuild\t-tags=|')" --arch amd64
expect fail "k6Patches declared but another tag set" \
  --buildinfo "$(edit 's|^(\tbuild\t-tags=)k6patched|${1}other|')" --arch amd64
expect fail "k6Patches declared but built without the patch-set tag" \
  --buildinfo "$(edit 's|^(\tbuild\t-tags=k6patched),k6patchset_[0-9a-f]+$|$1|')" --arch amd64
expect fail "built from other k6 patches than the manifest's" \
  --buildinfo "$INFO" --manifest "$(manifest '.k6Patches |= reverse')" --arch amd64
mkdir -p "$tmp/root/patches"
for p in $(jq -r '.k6Patches[]' "$MANIFEST"); do cp "$HERE/../$p" "$tmp/root/$p"; done
printf '\n' >> "$tmp/root/$(jq -r '.k6Patches[0]' "$MANIFEST")"
expect fail "a k6 patch edited since the build" --buildinfo "$INFO" --repo-root "$tmp/root" --arch amd64
expect fail "a k6 patch missing" --buildinfo "$INFO" --repo-root "$tmp/empty-root" --arch amd64
expect fail "k6 replaced by another directory" \
  --buildinfo "$(edit "s|\Q$PATCHED\E|/tmp/other-k6|")" --arch amd64
expect pass "no k6Patches: unreplaced k6 passes" \
  --buildinfo "$(edit '$_ = "" if m|^\t=>\t/tmp/xk6-load-toolkit/|')" --manifest "$(manifest 'del(.k6Patches)')" --arch amd64
expect fail "no k6Patches: replaced k6 fails" --buildinfo "$INFO" --manifest "$(manifest 'del(.k6Patches)')" --arch amd64
expect fail "wrong arch" --buildinfo "$INFO" --arch arm64
expect fail "CGO enabled" --buildinfo "$(edit 's/CGO_ENABLED=0/CGO_ENABLED=1/')" --arch amd64
expect fail "built for another OS" --buildinfo "$(edit 's/GOOS=linux/GOOS=darwin/')" --arch amd64
expect fail "a third-party module linked at another version" \
  --buildinfo "$(edit 's|(github.com/grafana/xk6-faker\t)v0.5.3|${1}v0.5.2|')" --arch amd64
expect fail "manifest pins a version the binary does not link" \
  --buildinfo "$INFO" --manifest "$(manifest '(.extensions[] | select(.name == "faker") | .version) = "v0.5.2"')" --arch amd64
expect fail "a third-party module replaced" \
  --buildinfo "$(edit 's|^(\tdep\tgithub.com/grafana/xk6-dns\t.*)$|$1\n\t=>\t../fork\t(devel)\t|')" --arch amd64
expect fail "another k6 version" --buildinfo "$(edit 's|(go.k6.io/k6/v2\t)v2.2.0|${1}v2.2.1|')" --arch amd64
expect fail "manifest k6Version differs" \
  --buildinfo "$INFO" --manifest "$(manifest '.k6Version = "v2.3.0"')" --arch amd64
expect fail "a declared extension missing from the binary" \
  --buildinfo "$(edit '$_ = "" if m|github.com/grafana/xk6-tcp\t|')" --arch amd64
expect fail "the toolkit missing from the binary" \
  --buildinfo "$(edit '$_ = "" if m|\tdep\tgithub.com/browserstack/xk6-load-toolkit\t|')" --arch amd64
expect fail "an undeclared extension linked" \
  --buildinfo "$(edit 's|^(\tdep\tgithub.com/grafana/xk6-tcp\t.*)$|$1\n\tdep\tgithub.com/example/xk6-extra\tv1.0.0\th1:x|')" --arch amd64
expect fail "a collector config module below its security floor" \
  --buildinfo "$(edit 's|(collector/config/configgrpc\t)v1\.71\.0|${1}v0.153.0|')" --arch amd64
expect fail "grpc below its security floor" \
  --buildinfo "$(edit 's|(\tgoogle.golang.org/grpc\t)v1\.85\.0|${1}v1.83.0|')" --arch amd64
expect fail "x/net below its security floor" \
  --buildinfo "$(edit 's|(\tgolang.org/x/net\t)v0\.64\.0|${1}v0.62.0|')" --arch amd64
expect fail "a floored module missing from the binary" \
  --buildinfo "$(edit '$_ = "" if m|collector/config/confighttp\t|')" --arch amd64
expect pass "a floored module above its floor" \
  --buildinfo "$(edit 's|(\tgoogle.golang.org/grpc\t)v1\.85\.0|${1}v1.86.1|')" --arch amd64
expect fail "a prerelease of a floor" \
  --buildinfo "$(edit 's|(\tgoogle.golang.org/grpc\t)v1\.85\.0|${1}v1.85.0-rc.1|')" --arch amd64
expect fail "a pseudo-version before a floor" \
  --buildinfo "$(edit 's|(\tgoogle.golang.org/grpc\t)v1\.85\.0|${1}v1.85.0-0.20261201000000-abcdef123456|')" --arch amd64
expect pass "a prerelease of a version above the floor" \
  --buildinfo "$(edit 's|(\tgoogle.golang.org/grpc\t)v1\.85\.0|${1}v1.86.0-rc.1|')" --arch amd64
expect fail "a floored module replaced" \
  --buildinfo "$(edit 's|^(\tdep\tgoogle.golang.org/grpc\t.*)$|$1\n\t=>\tgoogle.golang.org/grpc\tv1.83.0\th1:x|')" --arch amd64
expect fail "built with another Go than the go.mod toolchain" \
  --buildinfo "$(edit 's|^(k6-linux-amd64: )go1\.26\.12$|${1}go1.26.8|')" --arch amd64
printf 'module x\n\ngo 1.26.0\n' > "$tmp/no-toolchain.mod"
expect fail "go.mod without a toolchain line" --buildinfo "$INFO" --gomod "$tmp/no-toolchain.mod" --arch amd64

[[ "$failures" -eq 0 ]] || { echo "$failures release-gate test(s) failed"; exit 1; }
echo "all release-gate tests passed"
