#!/bin/bash
# ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
# Use of this source code is governed by a MIT-style license in LICENSE.
set -euo pipefail
compiler=go1.27.4-atomix.4f6a8029de04
case "$(uname -m)" in
  x86_64)
    arch=amd64
    digest=10feb8a526107c7200f83fd7721a0f8e59dd4187ecff6812ab30ea01d90125d4
    ;;
  aarch64)
    arch=arm64
    digest=488dcce53ca0a4a344e27b701820c48444dfd9e351f73e78c1e40fee1ae95523
    ;;
  *) echo "Unsupported compiler host $(uname -m)" >&2; exit 1 ;;
esac
asset="$compiler.linux-$arch.tar.gz"
archive="$RUNNER_TEMP/$asset"
curl --fail --location --silent --show-error --retry 3 --proto '=https' --tlsv1.2 \
  "https://github.com/hayabusa-cloud/go/releases/download/$compiler/$asset" -o "$archive"
echo "$digest  $archive" | sha256sum -c -
mkdir "$RUNNER_TEMP/zws-compiler"
tar -xzf "$archive" -C "$RUNNER_TEMP/zws-compiler"
echo "GOROOT=$RUNNER_TEMP/zws-compiler/go" >> "$GITHUB_ENV"
echo "$RUNNER_TEMP/zws-compiler/go/bin" >> "$GITHUB_PATH"
