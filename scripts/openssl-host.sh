#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cache="$root/.cache"
prefix="$cache/openssl-host"
if [[ -f "$prefix/lib/libcrypto.so.3" ]]; then exit 0; fi
mkdir -p "$cache" "$root/.work"
archive="$cache/openssl-3.5.10.tar.gz"
if [[ ! -f "$archive" ]]; then
  curl --fail --location --retry 3 https://github.com/openssl/openssl/releases/download/openssl-3.5.10/openssl-3.5.10.tar.gz --output "$archive"
fi
echo "809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03  $archive" | sha256sum --check -
source="$root/.work/openssl-host-source"
mkdir -p "$source"
tar -xzf "$archive" -C "$source" --strip-components=1
cd "$source"
./Configure linux-x86_64 shared no-tests no-apps no-docs --prefix="$prefix" --libdir=lib
make -j2
make install_sw
