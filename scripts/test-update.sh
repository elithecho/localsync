#!/usr/bin/env bash
# Exercise the installed launcher against local Git repositories only.
set -euo pipefail
launcher=$(cd "$(dirname "$0")/../bin" && pwd)/localsync
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
cd "$tmp"; git init -q upstream; cd upstream
git config user.name fixture; git config user.email fixture@localhost
mkdir bin; cp "$launcher" bin/; printf '{"name":"fixture","version":"1.0.0"}\n' >package.json
bun install --lockfile-only >/dev/null
git add .; git commit -qm first; git tag v1.0.0
cd ..; git clone -q upstream client; cmd=$tmp/client/bin/localsync
"$cmd" version | grep -F v1.0.0
cd upstream; echo next > marker; git add marker; git commit -qm next
"$cmd" update --check | grep -F '0 ahead, 1 behind'; test ! -e ../client/marker
cd ../client; touch local-only
if "$cmd" update; then exit 1; fi; test -e local-only && test ! -e marker
rm local-only; "$cmd" update; test "$(cat marker)" = next
"$cmd" update --check | grep -F '0 ahead, 0 behind'
git -c user.name=fixture -c user.email=fixture@localhost commit --allow-empty -qm local
if "$cmd" update; then exit 1; fi
