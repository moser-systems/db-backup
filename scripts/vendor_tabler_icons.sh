#!/usr/bin/env bash
# Vendor the Tabler icons used by the web UI (outline SVGs, MIT) into the package.
# Only the listed icons are copied; add a name here, re-run, and use {{ icon("name") }}.
set -euo pipefail

ICONS=(
  layout-dashboard api chart-line user logout
  sun moon device-desktop language check
  circle-check clock-exclamation alert-triangle help-circle
  database server calendar-time clock cloud-upload archive file-zip history
  player-play arrow-left filter-off download database-import brand-github
)

root="$(cd "$(dirname "$0")/.." && pwd)"
dest="$root/src/db_backup/static/tabler-icons"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

version="$(npm view @tabler/icons version)"
(cd "$tmp" && npm pack "@tabler/icons@${version}" --silent >/dev/null && tar -xzf ./*.tgz)

mkdir -p "$dest"
find "$dest" -name '*.svg' -delete
for name in "${ICONS[@]}"; do
  cp "$tmp/package/icons/outline/${name}.svg" "$dest/${name}.svg"
done
cp "$tmp/package/LICENSE" "$dest/LICENSE"
printf '%s\n' "$version" > "$dest/VERSION"
echo "Vendored ${#ICONS[@]} @tabler/icons $version icons into $dest"
