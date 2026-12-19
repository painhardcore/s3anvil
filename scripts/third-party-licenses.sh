#!/bin/sh
# Prints the license files of every crate s3anvil links, for the release archives to carry: MIT, BSD and
# Apache-2.0 ask that copies of the software include them.
set -eu
src=${CARGO_HOME:-$HOME/.cargo}/registry/src
echo "s3anvil includes the following third-party crates under their own licenses."
cargo tree --color never --locked -e normal --prefix none --format '{p}|{l}' | sed 's/ (\*)$//' | sort -u | while IFS='|' read -r pkg license; do
    name=${pkg%% *}; version=${pkg#* v}; version=${version%% *}
    [ "$name" = s3anvil ] && continue
    printf '\n==== %s %s (%s)\n' "$name" "$version" "$license"
    found=
    for f in "$src"/*/"$name-$version"/*; do
        case ${f##*/} in
        LICENSE* | LICENCE* | COPYING* | COPYRIGHT* | NOTICE* | UNLICENSE)
            [ -f "$f" ] || continue
            printf -- '---- %s\n' "${f##*/}"; cat "$f"; echo; found=1 ;;
        esac
    done
    [ -n "$found" ] || echo "$name $version ships no license file: see its license, $license" >&2
done
