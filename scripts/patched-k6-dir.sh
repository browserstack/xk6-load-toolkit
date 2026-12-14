#!/usr/bin/env bash
# patched-k6-dir.sh <k6-version> — prints the directory build.sh patches the k6 source in, for
# a manifest with k6Patches. The one definition of that path: build.sh builds there, and
# release-gate.sh and CI check the binary's build info against it. A fixed path, not a temp
# dir, because the replacement directory is recorded in the binary's build info, so a random
# path would make every build differ.
set -euo pipefail
version="${1:?usage: patched-k6-dir.sh <k6-version>}"
echo "/tmp/xk6-load-toolkit/k6-${version}-patched"
