#!/bin/sh
set -eu

version=2.5.0
install_root=${HOME:?HOME must be set}/.local/lib/kache

usage() {
  cat <<'EOF'
Usage: scripts/install-kache.sh [--install-root DIR] [--help]

Install the pinned Kache 2.5.0 release for macOS ARM64 or Linux x86_64.
The default root is ~/.local/lib/kache. No shell or Cargo configuration is changed.
EOF
}

while [ "$#" -gt 0 ]; do
  case $1 in
    --help|-h) usage; exit 0 ;;
    --install-root)
      [ "$#" -ge 2 ] || { echo "--install-root requires a directory" >&2; exit 2; }
      install_root=$2
      shift 2
      ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

os=$(uname -s)
arch=$(uname -m)
case "$os/$arch" in
  Darwin/arm64|Darwin/aarch64)
    asset=kache-aarch64-apple-darwin.tar.gz
    expected_sha=7dd1919c113afeb84a09aeb79de14f79b6ed60139da304872d2857a3fd92ed97
    expected_count=4
    ;;
  Linux/x86_64|Linux/amd64)
    asset=kache-x86_64-unknown-linux-musl.tar.gz
    expected_sha=483ddab1e0453cdf2c28285383e4ca16551fcd58ac6faed88c112edc44d3dca3
    expected_count=8
    ;;
  *) echo "unsupported platform: $os/$arch (supported: macOS ARM64, Linux x86_64)" >&2; exit 1 ;;
esac

if command -v shasum >/dev/null 2>&1; then
  hash_cmd=shasum
elif command -v sha256sum >/dev/null 2>&1; then
  hash_cmd=sha256sum
else
  echo "shasum or sha256sum is required" >&2
  exit 1
fi

tmp=$(mktemp -d "${TMPDIR:-/tmp}/kache-install.XXXXXX") || exit 1
stage=
cleanup() {
  for file in "$tmp"/*; do
    if [ -f "$file" ]; then unlink "$file"; fi
  done
  rmdir "$tmp"
  if [ -n "$stage" ] && [ -d "$stage" ]; then
    for file in "$stage"/*; do
      if [ -f "$file" ]; then unlink "$file"; fi
    done
    rmdir "$stage"
  fi
}
trap cleanup 0
trap 'exit 1' HUP INT TERM

url="https://github.com/kunobi-ninja/kache/releases/download/v$version/$asset"
curl -fsSL "$url" -o "$tmp/$asset"
if [ "$hash_cmd" = shasum ]; then
  actual_sha=$(shasum -a 256 "$tmp/$asset" | awk '{print $1}')
else
  actual_sha=$(sha256sum "$tmp/$asset" | awk '{print $1}')
fi
[ "$actual_sha" = "$expected_sha" ] || {
  echo "SHA-256 mismatch for $asset" >&2
  exit 1
}

tar -tzf "$tmp/$asset" > "$tmp/members"
count=0
has_kache=false
has_engine=false
seen_members='|'
while IFS= read -r member; do
  count=$((count + 1))
  case $seen_members in *"|$member|"*) echo "duplicate archive member: $member" >&2; exit 1 ;; esac
  seen_members="$seen_members$member|"
  case $member in
    kache) has_kache=true ;;
    kache-engine) has_engine=true ;;
    kache-cl|kache-clang-cl|kache.asc|kache-engine.asc|kache-cl.asc|kache-clang-cl.asc) ;;
    *) echo "unexpected archive member: $member" >&2; exit 1 ;;
  esac
done < "$tmp/members"
[ "$count" -eq "$expected_count" ] && [ "$has_kache" = true ] && [ "$has_engine" = true ] || {
  echo "unexpected Kache archive layout" >&2
  exit 1
}

tar -xzf "$tmp/$asset" -C "$tmp" kache kache-engine
for file in kache kache-engine; do
  [ -f "$tmp/$file" ] && [ ! -L "$tmp/$file" ] || {
    echo "Kache executable $file is missing or is not a regular file" >&2
    exit 1
  }
done
chmod 755 "$tmp/kache" "$tmp/kache-engine"
mkdir -p "$install_root"
stage=$(mktemp -d "$install_root/.install.XXXXXX") || exit 1
cp "$tmp/kache" "$tmp/kache-engine" "$stage/"
chmod 755 "$stage/kache" "$stage/kache-engine"
dest="$install_root/$version"
already_installed=false
if [ -e "$dest" ]; then
  [ -d "$dest" ] && [ ! -L "$dest" ] || {
    echo "$dest exists and is not a regular directory" >&2
    exit 1
  }
  for file in kache kache-engine; do
    [ -f "$dest/$file" ] && [ ! -L "$dest/$file" ] && cmp -s "$tmp/$file" "$dest/$file" || {
      echo "$dest contains a different or incomplete installation; remove it and retry" >&2
      exit 1
    }
  done
  already_installed=true
else
  mv "$stage" "$dest"
  stage=
fi

if [ "$already_installed" = true ]; then
  status="Already installed"
else
  status="Installed"
fi
cat <<EOF
$status Kache $version at $dest.

Opt in for a command with:
  RUSTC_WRAPPER="$dest/kache" cargo check

To temporarily bypass Kache:
  KACHE_DISABLED=1 RUSTC_WRAPPER="$dest/kache" cargo check

Remove the installation with:
  rm "$dest/kache" "$dest/kache-engine"
  rmdir "$dest"

No shell or Cargo configuration was changed.
EOF
