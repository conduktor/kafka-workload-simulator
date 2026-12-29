#!/bin/sh
# Gather redistribution notices from the exact packages in this static build.
set -eu
mkdir /licenses
cp LICENSE /licenses/
mkdir /licenses/openssl
cp LICENSE /licenses/openssl/LICENSE
printf "%s\n" "This product includes software developed by the OpenSSL Project (https://www.openssl.org/)." > /licenses/openssl/NOTICE
doc="$(rustc --print sysroot)/share/doc/rust"
gzip -c "$doc/COPYRIGHT-library.html" > /licenses/rust-library.html.gz
cp -R "$doc/licenses" /licenses/rust

target=$(rustc -vV | sed -n 's/^host: //p')
cargo metadata --format-version=1 --locked --offline --filter-platform "$target" > /tmp/metadata.json
jq -r '.packages[] | select(.source) | .manifest_path' /tmp/metadata.json > /tmp/manifests
while read -r manifest; do
    dir=${manifest%/*}
    dest=/licenses/${dir##*/}
    mkdir "$dest"
    case "$dir" in
        */rdkafka-sys-*) cp "$dir/librdkafka/LICENSES.txt" "$dest/" ;;
        *) for file in "$dir"/LICENSE* "$dir"/COPYING* "$dir"/NOTICE*; do
            if [ -f "$file" ]; then cp "$file" "$dest/"; fi
        done ;;
    esac
    test -n "$(ls -A "$dest")" || { echo "Missing notices for $dir" >&2; exit 1; }
done < /tmp/manifests
