#!/usr/bin/env bash
# Keep the two command-hook and app-server implementations fixed for the tests.
set -euo pipefail

dest=$(mktemp -d "${RUNNER_TEMP:?}/swarm-clis.XXXXXX")
cd "$dest"
case "$(uname -m)" in
  arm64)
    agy_arch=arm
    arch=arm64
    vendor=aarch64-apple-darwin
    agy_sha=f154fdbe81885c36565b74615a9ef6c7c92fb9c2bc29acb0a300bc5990691871
    codex_sha=0877c27c872a62c2eddf45f7d55653fea678608c65bf58393450a11d54eaf93f
    ;;
  x86_64)
    agy_arch=x64
    arch=x64
    vendor=x86_64-apple-darwin
    agy_sha=113e058df8c3e488c90f64ebb1dbdf7763ca01af7027ecfd73ae189f3c530366
    codex_sha=435e2cfd63a5e50002163291f85cc0652fd6891bede8051c634fabd685caf02a
    ;;
  *) echo "Unsupported runner architecture" >&2; exit 1 ;;
esac

# agy 1.5.18 checksums from Homebrew/homebrew-cask at 17a5d5edf4f7.
agy_url="https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.18-6386224290725888/darwin-$agy_arch/cli_mac_$arch.tar.gz"
codex_url="https://registry.npmjs.org/@openai/codex/-/codex-0.179.0-darwin-$arch.tgz"
curl -fsSL --retry 3 --max-time 180 -o agy.tar.gz "$agy_url"
curl -fsSL --retry 3 --max-time 180 -o codex.tgz "$codex_url"
printf '%s  %s\n' "$agy_sha" agy.tar.gz "$codex_sha" codex.tgz | shasum -a 256 -c -
tar -xzf agy.tar.gz antigravity
mv antigravity agy
tar -xzf codex.tgz
codex_bin="$dest/package/vendor/$vendor/bin"
./agy --version
"$codex_bin/codex" --version
printf '%s\n' "$dest" "$codex_bin" >> "${GITHUB_PATH:?}"
