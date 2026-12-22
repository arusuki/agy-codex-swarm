#!/usr/bin/env bash
set -euo pipefail

if command -v tmux; then
  exit 0
fi
if [[ $(uname -m) == arm64 ]]; then
  brew install tmux
  exit 0
fi

# Homebrew does not ship an Intel macOS bottle for tmux. Build only
# libevent and tmux, using the SDK's curses and the system toolchain.
export PATH=/usr/bin:/bin:/usr/sbin:/sbin
prefix=$(mktemp -d "${RUNNER_TEMP:?}/swarm-tmux.XXXXXX")
cd "$prefix"
curl -fsSL --retry 3 --max-time 120 -o libevent.tar.gz \
  https://github.com/libevent/libevent/releases/download/release-2.1.12-stable/libevent-2.1.12-stable.tar.gz
curl -fsSL --retry 3 --max-time 120 -o tmux.tar.gz \
  https://github.com/tmux/tmux/releases/download/3.6a/tmux-3.6a.tar.gz
shasum -a 256 -c - <<'CHECKSUMS'
92e6de1be9ec176428fd2367677e61ceffc2ee1cb119035037a27d346b0403bb  libevent.tar.gz
b6d8d9c76585db8ef5fa00d4931902fa4b8cbe8166f528f44fc403961a3f3759  tmux.tar.gz
CHECKSUMS
tar -xzf libevent.tar.gz
tar -xzf tmux.tar.gz
cd libevent-2.1.12-stable
./configure --quiet --prefix="$prefix" --disable-openssl --disable-samples --disable-libevent-regress --disable-shared
make -s -j4 install
cd "$prefix/tmux-3.6a"
CPPFLAGS="-I$prefix/include" LDFLAGS="-L$prefix/lib" ./configure --quiet --disable-utf8proc --prefix="$prefix"
make -s -j4 install
"$prefix/bin/tmux" -V
echo "$prefix/bin" >> "${GITHUB_PATH:?}"
