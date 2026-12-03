#!/bin/bash
set -euo pipefail
source_dir=${1:?fresh source directory required}
binary=${2:?absolute output binary required}
[[ "$binary" = /* ]] || exit 2
source_sha=0284ecf29deec3209991ef9bb23ecb97765c7fc8
version=0.4.114-soak.2
mkdir -p "$source_dir"
git -C "$source_dir" init -q
git -C "$source_dir" remote add origin https://github.com/superfly/flyctl.git
git -C "$source_dir" fetch --depth=1 origin "$source_sha"
git -C "$source_dir" checkout --detach "$source_sha"
test "$(git -C "$source_dir" rev-parse HEAD)" = "$source_sha"
cd "$source_dir"
go version
go mod edit -go=1.26.11
go mod edit -require=github.com/containerd/containerd/v2@v2.3.6
go mod edit -require=golang.org/x/net@v0.62.0
go mod edit -require=github.com/klauspost/compress@v1.20.2
go mod edit -require=github.com/andybalholm/brotli@v1.2.7
go mod edit -require=github.com/chainguard-dev/kaniko@v1.25.20
go mod edit -require=github.com/mark3labs/mcp-go@v1.5.1-0.20261109144041-2f5b9637ea84
go mod edit -require=go.opentelemetry.io/otel@v1.47.0
go mod edit -require=go.opentelemetry.io/otel/sdk@v1.47.0
go mod edit -require=go.opentelemetry.io/otel/trace@v1.47.0
go mod tidy
go mod verify
git diff -- go.mod go.sum >"${binary}.dependency.patch"
git rev-parse HEAD >"${binary}.source.sha"
cp go.mod "${binary}.go.mod"
cp go.sum "${binary}.go.sum"
go list -m -json all >"${binary}.modules.json"
CGO_ENABLED=0 go build -mod=readonly -tags production \
    -ldflags "-X github.com/superfly/flyctl/internal/buildinfo.buildVersion=${version} -X github.com/superfly/flyctl/internal/buildinfo.commit=${source_sha}+soak.2 -X github.com/superfly/flyctl/internal/buildinfo.buildDate=$(git show -s --format=%cI HEAD)" \
    -o "$binary" .
go version -m "$binary" >"${binary}.buildinfo"
"$binary" version
"$binary" logs --help | awk '/--no-tail/ {found=1; print} END {exit !found}'
"$binary" deploy --help | awk '/--remote-only/ {found=1; print} END {exit !found}'
"$binary" deploy --help | awk '/--build-only/ {found=1; print} END {exit !found}'
"$binary" deploy --help | awk '/--image-label/ {found=1; print} END {exit !found}'
"$binary" machine list --help | awk '/--json/ {found=1; print} END {exit !found}'
