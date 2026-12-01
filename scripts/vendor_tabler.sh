#!/usr/bin/env bash
# Vendor the latest @tabler/core CSS/JS into the package (no CDN at runtime).
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
dest="$root/src/db_backup/static/tabler"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

version="$(npm view @tabler/core version)"
(cd "$tmp" && npm pack "@tabler/core@${version}" --silent && tar -xzf ./*.tgz \
  package/dist/css/tabler.min.css package/dist/js/tabler.min.js)

mkdir -p "$dest"
cp "$tmp/package/dist/css/tabler.min.css" "$dest/tabler.min.css"
cp "$tmp/package/dist/js/tabler.min.js" "$dest/tabler.min.js"
printf '%s\n' "$version" > "$dest/VERSION"
echo "Vendored @tabler/core $version into $dest"
