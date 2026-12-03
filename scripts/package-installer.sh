#!/bin/sh
set -eu

version=$1
dist_dir=$2
case "$version" in
    ''|*[!0-9A-Za-z.+-]*) printf 'Invalid release version\n' >&2; exit 1 ;;
esac

template="$(dirname "$0")/limebase-installer.sh"
checksums=$(
    cd "$dist_dir"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "limebase-$version-"*.tar.gz
    else
        shasum -a 256 "limebase-$version-"*.tar.gz
    fi
)
{
    cat "$template"
    printf "\ninstall_limebase '%s' '\n%s\n'\n" "$version" "$checksums"
} > "$dist_dir/limebase-installer.sh"
