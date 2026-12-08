#!/usr/bin/env bash
# build.sh — build a k6 binary with every extension listed in a manifest.
#
# Usage:
#   ./build.sh [--manifest <path>] [--repo-root <path>] [--k6-version <ver>] [--output <path>]
#
# Defaults: --manifest ./extensions.json, --repo-root the directory of this
# script, --k6-version the manifest's "k6Version", --output ./dist/k6.
# GOOS / GOARCH from the environment select the target; CGO is always off.
#
# "k6Patches" (optional) lists repo-relative patch files applied to the k6 source
# before the build: the pinned k6 module is fetched through the Go module proxy,
# copied to a fixed directory, patched with `git apply`, and handed to xk6 with
# --replace, with -tags k6patched so the code that uses the patched k6's hooks
# is compiled in, and -tags k6patchset_<hash> (scripts/k6-patch-set-hash.sh) so the
# binary names the patch content it was built from. A patch that no longer applies
# (k6 version drift) fails the build, and so does a binary that was not linked
# against the patched copy.
#
# Each manifest entry has exactly one of:
#   "repoPath": a directory relative to --repo-root  -> --with <module>=<dir>
#   "version":  a module version                     -> --with <module>@<version>
# An entry with both, or neither, fails the build: a pin must never be ignored.
#
# Requires xk6, jq and go on PATH (and git when k6Patches is set).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$SCRIPT_DIR"
MANIFEST="$SCRIPT_DIR/extensions.json"
OUTPUT="$SCRIPT_DIR/dist/k6"
K6_VERSION=""

for arg in "$@"; do
  case "$arg" in
    -h|--help) grep -E '^# ' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
  esac
done

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo-root)  REPO_ROOT="$2"; shift 2 ;;
    --k6-version) K6_VERSION="$2"; shift 2 ;;
    --output)     OUTPUT="$2"; shift 2 ;;
    --manifest)   MANIFEST="$2"; shift 2 ;;
    *) echo "Unknown arg: $1" >&2; exit 1 ;;
  esac
done

# Absolute before anything changes directory: patch paths below are resolved against it
# from inside the patched k6 copy, so a relative --repo-root (e.g. ".") would break there.
REPO_ROOT="$(cd "$REPO_ROOT" 2>/dev/null && pwd)" || { echo "Repo root not found" >&2; exit 1; }

[[ -f "$MANIFEST" ]] || { echo "Manifest not found: $MANIFEST" >&2; exit 1; }
command -v jq >/dev/null 2>&1 || { echo "jq is required to parse the manifest" >&2; exit 1; }
command -v xk6 >/dev/null 2>&1 || { echo "xk6 is not on PATH; install with: go install go.k6.io/xk6/cmd/xk6@<version>" >&2; exit 1; }

if [[ -z "$K6_VERSION" ]]; then
  K6_VERSION="$(jq -r '.k6Version // ""' "$MANIFEST")"
fi
[[ -n "$K6_VERSION" ]] || { echo "No k6 version: pass --k6-version or set k6Version in the manifest" >&2; exit 1; }

WITH_ARGS=()
# "|" rather than tab: tab is IFS whitespace, so an empty field would collapse
# and shift the later columns, silently turning a version into a path.
while IFS='|' read -r name module repo_path version; do
  if [[ -n "$repo_path" && -n "$version" ]]; then
    echo "[build] ERROR: extension '$name' sets both repoPath and version; the pin would be ignored" >&2
    exit 1
  fi
  if [[ -n "$repo_path" ]]; then
    ext_path="$(cd "$REPO_ROOT" && cd "$repo_path" 2>/dev/null && pwd)" || {
      echo "[build] ERROR: extension '$name' source missing at $REPO_ROOT/$repo_path" >&2; exit 1; }
    echo "[build] + $name  ($module)  <- $ext_path"
    WITH_ARGS+=(--with "${module}=${ext_path}")
  else
    if [[ -z "$version" ]]; then
      echo "[build] ERROR: extension '$name' has neither repoPath nor version" >&2
      exit 1
    fi
    echo "[build] + $name  (${module}@${version})"
    WITH_ARGS+=(--with "${module}@${version}")
  fi
done < <(jq -r '.extensions[] | [.name, .module, (.repoPath // ""), (.version // "")] | join("|")' "$MANIFEST")

[[ ${#WITH_ARGS[@]} -gt 0 ]] || { echo "[build] manifest is empty, nothing to build" >&2; exit 1; }

K6_PATCHES=()
while IFS= read -r patch_path; do
  [[ -n "$patch_path" ]] && K6_PATCHES+=("$patch_path")
done < <(jq -r '(.k6Patches // [])[]' "$MANIFEST")

REPLACE_ARGS=()
PATCHED_K6_DIR=""
if [[ ${#K6_PATCHES[@]} -gt 0 ]]; then
  command -v git >/dev/null 2>&1 || { echo "[build] ERROR: git is required to apply k6Patches" >&2; exit 1; }
  command -v go >/dev/null 2>&1 || { echo "[build] ERROR: go is required to apply k6Patches" >&2; exit 1; }
  k6_major="${K6_VERSION#v}"
  k6_major="${k6_major%%.*}"
  K6_MODULE="go.k6.io/k6"
  if [[ "$k6_major" =~ ^[0-9]+$ && "$k6_major" -ge 2 ]]; then
    K6_MODULE="go.k6.io/k6/v${k6_major}"
  fi
  k6_src_dir="$(go mod download -json "${K6_MODULE}@${K6_VERSION}" | jq -r '.Dir // empty')"
  [[ -n "$k6_src_dir" && -d "$k6_src_dir" ]] || {
    echo "[build] ERROR: could not download ${K6_MODULE}@${K6_VERSION} source" >&2; exit 1; }
  # A fixed path, not a temp dir (scripts/patched-k6-dir.sh, which release-gate.sh also reads):
  # the replacement directory is recorded in the binary's build info, so a random path would
  # make every build differ.
  PATCHED_K6_DIR="$("$SCRIPT_DIR/scripts/patched-k6-dir.sh" "$K6_VERSION")"
  PATCHED_K6_BASE="$(dirname "$PATCHED_K6_DIR")"
  # The base directory is shared, fixed and under /tmp, so it must be ours before anything in
  # it is deleted or trusted: created 0700, not a symlink, owned by this user. /tmp's sticky bit
  # then keeps anyone else from replacing it. One user per host can build patched k6: the path
  # is fixed by the reproducibility requirement above, so a second user gets the error below
  # (remove the directory, or build in a container as builder.Dockerfile and CI do).
  (umask 077 && mkdir -p "$PATCHED_K6_BASE")
  if [[ -L "$PATCHED_K6_BASE" || ! -d "$PATCHED_K6_BASE" || ! -O "$PATCHED_K6_BASE" ]]; then
    echo "[build] ERROR: ${PATCHED_K6_BASE} exists and is not a directory owned by $(id -un); remove it and rebuild" >&2
    exit 1
  fi
  chmod 0700 "$PATCHED_K6_BASE"
  # Serialise builds on this host: two concurrent builds would delete and patch the same copy.
  # The lock lives in the 0700 directory and is held until this script exits.
  lock="${PATCHED_K6_BASE}/build.lock"
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$lock"
    flock -w 1800 9 || { echo "[build] ERROR: another build holds ${lock}" >&2; exit 1; }
  else
    # No flock (macOS): mkdir is atomic, and the trap releases the lock on exit. The holder
    # writes its pid into the lock, so a lock left by a build that was killed (SIGKILL, a
    # closed terminal: no trap runs) is reclaimed instead of blocking every later build for
    # 30 minutes. Only this user's builds share the 0700 base directory, so kill -0 can
    # always see the holder.
    waited=0
    until mkdir "${lock}.d" 2>/dev/null; do
      holder="$(cat "${lock}.d/pid" 2>/dev/null || true)"
      if [[ "$holder" =~ ^[0-9]+$ ]] && ! kill -0 "$holder" 2>/dev/null; then
        # Re-read right before removing, so a lock another waiter has just re-taken is kept.
        if [[ "$(cat "${lock}.d/pid" 2>/dev/null || true)" == "$holder" ]]; then
          echo "[build] removing a stale lock left by build pid ${holder}, which is no longer running" >&2
          rm -rf "${lock}.d"
        fi
        continue
      fi
      [[ "$waited" -lt 1800 ]] || { echo "[build] ERROR: another build (pid ${holder:-unknown}) holds ${lock}.d" >&2; exit 1; }
      sleep 2; waited=$((waited + 2))
    done
    echo "$$" > "${lock}.d/pid"
    trap 'rm -rf "${lock}.d" 2>/dev/null || true' EXIT
  fi
  rm -rf "$PATCHED_K6_DIR"
  cp -R "$k6_src_dir" "$PATCHED_K6_DIR"
  chmod -R u+w "$PATCHED_K6_DIR"
  for patch_path in "${K6_PATCHES[@]}"; do
    patch_file="${REPO_ROOT}/${patch_path}"
    [[ -f "$patch_file" ]] || { echo "[build] ERROR: patch ${patch_path} not found at ${patch_file}" >&2; exit 1; }
    if ! (cd "$PATCHED_K6_DIR" && git apply --check -p1 "$patch_file"); then
      echo "[build] ERROR: patch ${patch_path} does not apply to k6 ${K6_VERSION}" >&2
      exit 1
    fi
    (cd "$PATCHED_K6_DIR" && git apply -p1 "$patch_file")
    echo "[build] patched k6 ${K6_VERSION} with ${patch_path}"
  done
  REPLACE_ARGS=(--replace "${K6_MODULE}=${PATCHED_K6_DIR}")
  # The patch set this copy was made from, recorded in the binary as a build tag no file uses,
  # so release-gate.sh can check the patch content and not only the directory.
  patch_set="$("$SCRIPT_DIR/scripts/k6-patch-set-hash.sh" "$MANIFEST" "$REPO_ROOT")"
  # The code that uses the patched k6's hooks builds only with -tags k6patched. --build-flags
  # replaces xk6's defaults, so they are repeated here unchanged.
  REPLACE_ARGS+=(--build-flags -trimpath --build-flags "-ldflags=-s -w" --build-flags "-tags=k6patched,k6patchset_${patch_set}")
fi

mkdir -p "$(dirname "$OUTPUT")"
echo "[build] k6=${K6_VERSION} GOOS=${GOOS:-host} GOARCH=${GOARCH:-host} output=${OUTPUT} extensions=$((${#WITH_ARGS[@]} / 2))"

# xk6 reads K6_VERSION from the environment as its --k6-version flag, so pass
# the version only as the flag, never also as a positional argument.
# Module-proxy fetches fail transiently; retry, resuming from the module cache.
attempt=1
until CGO_ENABLED=0 xk6 build --verbose --k6-version "$K6_VERSION" "${WITH_ARGS[@]}" ${REPLACE_ARGS[@]+"${REPLACE_ARGS[@]}"} --output "$OUTPUT"; do
  if [[ "$attempt" -ge 3 ]]; then
    echo "[build] FAILED after ${attempt} attempts" >&2
    exit 1
  fi
  echo "[build] attempt ${attempt}/3 failed; retrying in $((attempt * 15))s" >&2
  sleep $((attempt * 15))
  attempt=$((attempt + 1))
done

# A replace xk6 dropped would ship stock k6 with exit 0; the build info names the replacement.
if [[ -n "$PATCHED_K6_DIR" ]] &&
    ! go version -m "$OUTPUT" | awk -v dir="$PATCHED_K6_DIR" '$1 == "=>" && $2 == dir { found = 1 } END { exit !found }'; then
  echo "[build] ERROR: ${OUTPUT} was not built against the patched k6 (${PATCHED_K6_DIR})" >&2
  exit 1
fi

echo "[build] done -> $OUTPUT"
