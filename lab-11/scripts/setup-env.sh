#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
mkdir -p container-data
if [ ! -e container-data/writer ]; then
    marker=$(mktemp container-data/writer.XXXXXX)
    printf 'db-a\n' > "$marker"
    chmod 0644 "$marker"
    ln "$marker" container-data/writer || test -f container-data/writer
    rm -f -- "$marker"
fi
[ ! -e .env ] || exit 0

umask 077
file=$(mktemp .env.XXXXXX)
trap 'rm -f -- "$file"' EXIT
for key in DB_ADMIN_PASSWORD DB_APP_PASSWORD DB_READ_PASSWORD DB_REPL_PASSWORD DB_MONITOR_PASSWORD GRAFANA_ADMIN_PASSWORD; do
    printf '%s=%s\n' "$key" "$(openssl rand -hex 24)"
done > "$file"
ln "$file" .env
