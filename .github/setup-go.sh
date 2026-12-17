#!/bin/bash
# ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
# Use of this source code is governed by a MIT-style license in LICENSE.
set -euo pipefail
compiler=go1.27.4-atomix.4f6a8029de04
archive="$RUNNER_TEMP/$compiler.linux-amd64.tar.gz"
curl --fail --location --proto '=https' --tlsv1.2 "https://github.com/hayabusa-cloud/go/releases/download/$compiler/$compiler.linux-amd64.tar.gz" -o "$archive"
echo "10feb8a526107c7200f83fd7721a0f8e59dd4187ecff6812ab30ea01d90125d4  $archive" | sha256sum -c -
mkdir "$RUNNER_TEMP/zws-compiler"
tar -xzf "$archive" -C "$RUNNER_TEMP/zws-compiler"
echo "GOROOT=$RUNNER_TEMP/zws-compiler/go" >> "$GITHUB_ENV"
echo "$RUNNER_TEMP/zws-compiler/go/bin" >> "$GITHUB_PATH"
