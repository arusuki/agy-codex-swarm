#!/usr/bin/env bash
# Keep the two command-hook and app-server implementations fixed for the tests.
set -euo pipefail

dest=$(mktemp -d "${RUNNER_TEMP:?}/swarm-clis.XXXXXX")
cd "$dest"
os=$(uname -s | tr '[:upper:]' '[:lower:]')
file_os=mac
codex_hash_bits=256
case "$os-$(uname -m)" in
  darwin-arm64)
    agy_arch=arm
    arch=arm64
    vendor=aarch64-apple-darwin
    agy_sha=f154fdbe81885c36565b74615a9ef6c7c92fb9c2bc29acb0a300bc5990691871
    codex_sha=0877c27c872a62c2eddf45f7d55653fea678608c65bf58393450a11d54eaf93f
    ;;
  darwin-x86_64)
    agy_arch=x64
    arch=x64
    vendor=x86_64-apple-darwin
    agy_sha=113e058df8c3e488c90f64ebb1dbdf7763ca01af7027ecfd73ae189f3c530366
    codex_sha=435e2cfd63a5e50002163291f85cc0652fd6891bede8051c634fabd685caf02a
    ;;
  linux-aarch64)
    file_os=linux
    agy_arch=arm
    arch=arm64
    vendor=aarch64-unknown-linux-musl
    agy_sha=97799abac91ba0b29b77598b62f903b866461da17680263a182fef2cb796ab0d
    codex_hash_bits=512
    codex_sha=942f2bbbbf41aac338e4c812e460fba1160ab9c469ecaacaad23e493d58c79c3993c9d8cf4741cfd10079fb92e8ef7af4b9503406d5df9e04013102f2fd8d3ce
    ;;
  linux-x86_64)
    file_os=linux
    agy_arch=x64
    arch=x64
    vendor=x86_64-unknown-linux-musl
    agy_sha=a4960723ed9cf5b5ac72ed541db8df4d62741795261eb93a4681006ccb23d5ad
    codex_hash_bits=512
    codex_sha=e3edec707b872f22e4c2f7ae20489f4ef05e349abe3fae98d52fdefdbe83849d3b7a0a1bb34ca37cba83b7878b82b287a868e364e6463c2ec3e84c6519604ca8
    ;;
  *) echo "Unsupported runner architecture" >&2; exit 1 ;;
esac

# agy 1.5.18 checksums from Homebrew/homebrew-cask at 17a5d5edf4f7.
agy_url="https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.18-6386224290725888/$os-$agy_arch/cli_${file_os}_$arch.tar.gz"
codex_url="https://registry.npmjs.org/@openai/codex/-/codex-0.179.0-$os-$arch.tgz"
curl -fsSL --retry 3 --max-time 180 -o agy.tar.gz "$agy_url"
curl -fsSL --retry 3 --max-time 180 -o codex.tgz "$codex_url"
echo "$agy_sha  agy.tar.gz" | shasum -a 256 -c -
echo "$codex_sha  codex.tgz" | shasum -a "$codex_hash_bits" -c -
tar -xzf agy.tar.gz antigravity
mv antigravity agy
tar -xzf codex.tgz
codex_bin="$dest/package/vendor/$vendor/bin"
./agy --version
"$codex_bin/codex" --version
printf '%s\n' "$dest" "$codex_bin" >> "${GITHUB_PATH:?}"
