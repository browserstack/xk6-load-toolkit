#!/usr/bin/env bash
# check-source-md.sh — fail when SOURCE.md no longer lists what the build uses:
# the manifest's k6 version, every k6 patch, every pinned extension at its
# version, the Go version CI builds with (which go.mod's toolchain line must
# name), and the Go image and xk6 version builder.Dockerfile builds the
# release records with.
#
#   scripts/check-source-md.sh [--manifest extensions.json] [--source SOURCE.md]
#     [--ci .github/workflows/ci.yml] [--builder builder.Dockerfile]
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MANIFEST="$ROOT/extensions.json"
SOURCE="$ROOT/SOURCE.md"
CI="$ROOT/.github/workflows/ci.yml"
BUILDER="$ROOT/builder.Dockerfile"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --manifest) MANIFEST="$2"; shift 2 ;;
    --source) SOURCE="$2"; shift 2 ;;
    --ci) CI="$2"; shift 2 ;;
    --builder) BUILDER="$2"; shift 2 ;;
    *) echo "check-source-md: unknown argument $1" >&2; exit 2 ;;
  esac
done

errors=0
fail() { echo "check-source-md: $*" >&2; errors=$((errors + 1)); }

# A row matches when it names the module in backticks and the version as a cell.
row_has() { grep -F -- "\`$1\`" "$SOURCE" | grep -qF -- "| $2 |"; }

k6_version="$(jq -r '.k6Version' "$MANIFEST")"
row_has "go.k6.io/k6/v2" "$k6_version" || fail "k6 $k6_version is not listed"

while IFS= read -r patch; do
  [[ -n "$patch" ]] || continue
  grep -qF -- "[\`$patch\`]" "$SOURCE" || fail "k6 patch $patch is not listed"
  [[ -f "$(dirname "$MANIFEST")/$patch" ]] || fail "k6 patch $patch does not exist"
done < <(jq -r '(.k6Patches // [])[]' "$MANIFEST")
listed_patches="$(grep -cE '^\| \[`patches/[^`]+\.patch`\]' "$SOURCE" || true)"
declared_patches="$(jq '(.k6Patches // []) | length' "$MANIFEST")"
[[ "$listed_patches" -eq "$declared_patches" ]] || fail "lists $listed_patches k6 patches, the manifest declares $declared_patches"

while IFS='|' read -r module version; do
  row_has "$module" "$version" || fail "$module $version is not listed"
done < <(jq -r '.extensions[] | select(.version) | "\(.module)|\(.version)"' "$MANIFEST")

listed="$(grep -cE '^\| [a-z0-9-]+ \| `github\.com/grafana/xk6-' "$SOURCE" || true)"
pinned="$(jq '[.extensions[] | select(.version)] | length' "$MANIFEST")"
[[ "$listed" -eq "$pinned" ]] || fail "lists $listed extensions, the manifest pins $pinned"

go_version="$(sed -nE 's/.*go-version: "([0-9.]+)".*/\1/p' "$CI" | head -1)"
[[ -n "$go_version" ]] || fail "no go-version in $CI"
grep -qF "go${go_version}," "$SOURCE" || fail "Go toolchain go${go_version} (from $CI) is not listed"
toolchain="$(awk '$1 == "toolchain" { print $2; exit }' "$ROOT/go.mod")"
[[ "$toolchain" == "go${go_version}" ]] || fail "go.mod toolchain '${toolchain:-<missing>}' is not go${go_version} (from $CI)"

go_image="$(sed -nE 's/^FROM .*(golang:[^ ]+@sha256:[0-9a-f]{64}).*/\1/p' "$BUILDER" | head -1)"
[[ -n "$go_image" ]] || fail "no pinned golang image in $BUILDER"
grep -qF "\`$go_image\`" "$SOURCE" || fail "Go image $go_image (from $BUILDER) is not listed"
[[ "$go_image" == "golang:${go_version}-"* ]] || fail "Go image $go_image (from $BUILDER) is not go${go_version} (from $CI)"

xk6_version="$(sed -nE 's#.*go\.k6\.io/xk6/cmd/xk6@(v[0-9.]+).*#\1#p' "$BUILDER" | head -1)"
[[ -n "$xk6_version" ]] || fail "no pinned xk6 in $BUILDER"
grep -qE "^\| xk6 \| ${xk6_version//./\\.} " "$SOURCE" || fail "xk6 $xk6_version (from $BUILDER) is not listed"

[[ "$errors" -eq 0 ]] || exit 1
echo "check-source-md: SOURCE.md matches the manifest and go${go_version}"
