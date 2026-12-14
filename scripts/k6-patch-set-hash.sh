#!/usr/bin/env bash
# k6-patch-set-hash.sh <manifest> <repo-root> — prints the k6 patch-set hash: the sha256 of the
# manifest's k6Version line followed by one `sha256sum` line per k6Patches entry, in manifest
# order. It names exactly the source a patched k6 was built from: the pinned k6 module (whose
# content the Go checksum database fixes) and these patch files. build.sh records it in the
# binary as the build tag k6patchset_<hash>, next to k6patched (tags are part of the Go build
# info; -ldflags is not under -trimpath, and no source file uses the tag), and release-gate.sh
# recomputes it, so a binary built from other patch content than the manifest's fails the gate
# even when it was linked against the expected directory.
# Prints nothing when the manifest has no k6Patches.
set -euo pipefail
manifest="${1:?usage: k6-patch-set-hash.sh <manifest> <repo-root>}"
root="${2:?usage: k6-patch-set-hash.sh <manifest> <repo-root>}"
patches=()
while IFS= read -r p; do [[ -n "$p" ]] && patches+=("$p"); done < <(jq -r '(.k6Patches // [])[]' "$manifest")
[[ ${#patches[@]} -gt 0 ]] || exit 0
{
  jq -r '"k6Version " + (.k6Version // "")' "$manifest"
  for p in "${patches[@]}"; do
    [[ -f "$root/$p" ]] || { echo "k6-patch-set-hash: patch $p not found under $root" >&2; exit 1; }
    printf '%s  %s\n' "$(sha256sum < "$root/$p" | cut -d' ' -f1)" "$p"
  done
} | sha256sum | cut -d' ' -f1
