#!/bin/sh
# Exercise the published installer and its binary, substituting the local
# release artifact for the GitHub download before that release exists.
set -eu
dist=$(cd "$1" && pwd)
version=$2
tmp=$(mktemp -d)
server_pid=
cleanup() {
    if [ -n "$server_pid" ]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
    fi
    rm -rf "$tmp"
}
trap cleanup EXIT
mkdir "$tmp/shim"
cat > "$tmp/shim/curl" <<'EOF'
#!/bin/sh
set -eu
while [ "$1" != -o ]; do shift; done
archive=$2
cp "$LIMEBASE_TEST_DIST/$archive" "$archive"
EOF
chmod +x "$tmp/shim/curl"
sh scripts/package-installer.sh "$version" "$dist"
PATH="$tmp/shim:$PATH" LIMEBASE_INSTALL_DIR="$tmp/bin" LIMEBASE_TEST_DIST="$dist" sh "$dist/install.sh"
export LIMEBASE_AUTH_TOKEN="$(openssl rand -base64 32)"
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -base64 32)"
"$tmp/bin/limebase" --listen 127.0.0.1:0 --dir "$tmp/data" 2>"$tmp/server.log" &
server_pid=$!
for _ in $(seq 1 100); do
    origin=$(sed -n 's/^Serving limebase on //p' "$tmp/server.log")
    if [ -n "$origin" ]; then break; fi
    kill -0 "$server_pid" || { cat "$tmp/server.log" >&2; exit 1; }
    sleep 0.1
done
for mode in disk memory; do
    reply=$(curl -fsS -H "Authorization: Bearer $LIMEBASE_AUTH_TOKEN" \
        -H "Content-Type: application/json" --data '["SET","installed","yes"]' \
        "$origin/kv/$mode/smoke/")
    test "$reply" = '{"result":"OK"}'
done
