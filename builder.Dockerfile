# builder.Dockerfile — the reference build of the k6 binary (see SOURCE.md).
#
# The release workflow builds every release with this file and attaches the
# build-info and `go version -m` output it produces. A rebuild with the same
# TOOLKIT_COMMIT and TOOLKIT_DIR gives the same binary, byte for byte:
#
#   docker build -f builder.Dockerfile --target release-assets \
#     --build-arg TOOLKIT_COMMIT=<commit> --build-arg TOOLKIT_DIR=<dir> \
#     --build-arg TOOLKIT_TAG=<tag> --build-arg ARCH=amd64|arm64 \
#     --output type=local,dest=out "$(mktemp -d)"   # empty context: the stage clones the repo
#
# The Go image digest and the xk6 version are the pins SOURCE.md lists under
# "Build tools"; scripts/check-source-md.sh fails when they disagree.
FROM --platform=linux/amd64 golang:1.26.11-bookworm@sha256:dc40a13b61304647ed7e5d581d246b86413dfc29d63c6d018310feb93cd98fc0 AS k6-builder

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates git jq && \
    rm -rf /var/lib/apt/lists/*

RUN go install go.k6.io/xk6/cmd/xk6@v1.4.12 && ln -sf /go/bin/xk6 /usr/local/bin/xk6

# The commit to build, and the directory to check it out to. Go records that
# directory in the binary, so it is part of the binary's contents.
ARG TOOLKIT_COMMIT
ARG TOOLKIT_DIR=/src/xk6-load-toolkit
ARG TOOLKIT_TAG=
ARG ARCH=amd64

RUN test -n "$TOOLKIT_COMMIT" || { echo "TOOLKIT_COMMIT is required" >&2; exit 1; }; \
    git clone https://github.com/browserstack/xk6-load-toolkit.git "$TOOLKIT_DIR" && \
    git -C "$TOOLKIT_DIR" checkout --detach "$TOOLKIT_COMMIT"

WORKDIR $TOOLKIT_DIR
# The jq filter stays on ONE line: a Dockerfile ends an instruction at any line
# break without a trailing backslash, even inside a quoted string.
RUN GOOS=linux GOARCH="$ARCH" CGO_ENABLED=0 ./build.sh --output /out/k6 && \
    scripts/release-gate.sh --binary /out/k6 --arch "$ARCH" && \
    go version -m /out/k6 > "/out/go-version-m-$ARCH.txt" && \
    jq -n --arg tag "$TOOLKIT_TAG" --arg commit "$(git rev-parse HEAD)" --arg toolkitDir "$TOOLKIT_DIR" \
      --arg k6Version "$(jq -r .k6Version extensions.json)" --arg arch "$ARCH" \
      --arg sha256 "$(sha256sum /out/k6 | cut -d' ' -f1)" \
      '{repository: "https://github.com/browserstack/xk6-load-toolkit.git", tag: $tag, commit: $commit, toolkitDir: $toolkitDir, k6Version: $k6Version, arch: $arch, sha256: $sha256}' \
      > "/out/build-info-$ARCH.json"

# Only the metadata leaves the build: the binary itself is not published.
FROM scratch AS release-assets
ARG ARCH=amd64
COPY --from=k6-builder /out/build-info-${ARCH}.json /out/go-version-m-${ARCH}.txt /
