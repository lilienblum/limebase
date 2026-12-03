#!/bin/sh
set -eu

fail() {
    printf 'limebase installer: %s\n' "$*" >&2
    exit 1
}

install_limebase() {
    version=$1
    case "$(uname -s)/$(uname -m)" in
        Linux/x86_64) platform=linux-x86_64-gnu ;;
        Linux/aarch64|Linux/arm64) platform=linux-aarch64-gnu ;;
        Darwin/x86_64) platform=darwin-x86_64 ;;
        Darwin/arm64) platform=darwin-aarch64 ;;
        *) fail "unsupported platform: $(uname -s)/$(uname -m)" ;;
    esac

    archive="limebase-$version-$platform.tar.gz"
    checksum=$(printf '%s\n' "$2" | awk -v archive="$archive" '$2 == archive { print $1 }')
    [ -n "$checksum" ] || fail "no published archive for $platform"

    if [ "$(id -u)" -eq 0 ]; then
        default_dir=/usr/local/bin
    else
        default_dir="$HOME/.local/bin"
    fi
    bin_dir=${LIMEBASE_INSTALL_DIR:-$default_dir}
    case "$bin_dir" in
        /*) ;;
        *) fail 'LIMEBASE_INSTALL_DIR must be an absolute path' ;;
    esac

    work_dir=$(mktemp -d)
    staged=
    trap 'rm -rf "$work_dir"; if [ -n "$staged" ]; then rm -f "$staged"; fi' 0
    trap 'exit 1' HUP INT TERM
    cd "$work_dir"
    curl --proto '=https' --tlsv1.2 -fsSL -o "$archive" \
        "https://github.com/lilienblum/limebase/releases/download/v$version/$archive"

    if command -v sha256sum >/dev/null 2>&1; then
        printf '%s  %s\n' "$checksum" "$archive" | sha256sum -c - >/dev/null
    else
        printf '%s  %s\n' "$checksum" "$archive" | shasum -a 256 -c - >/dev/null
    fi

    tar -xzf "$archive" limebase
    mkdir -p "$bin_dir"
    [ ! -d "$bin_dir/limebase" ] || fail "$bin_dir/limebase is a directory"
    staged=$(mktemp "$bin_dir/.limebase.XXXXXX")
    install -m 755 limebase "$staged"
    mv -f "$staged" "$bin_dir/limebase"
    staged=
    printf 'Installed Limebase %s to %s/limebase\n' "$version" "$bin_dir"
    case ":$PATH:" in
        *":$bin_dir:"*) ;;
        *) printf 'Add %s to PATH to run limebase by name.\n' "$bin_dir" ;;
    esac
}
