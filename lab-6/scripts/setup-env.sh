#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

if [ -e .env ]; then
    echo 'Используем существующий .env'
    exit 0
fi

umask 077
pending_env=$(mktemp .env.XXXXXX)
trap 'rm -f -- "$pending_env"' EXIT
for key in DB_ADMIN_PASSWORD DB_APP_PASSWORD DB_READ_PASSWORD DB_REPL_PASSWORD DB_MONITOR_PASSWORD GRAFANA_ADMIN_PASSWORD; do
    value=$(openssl rand -hex 24)
    printf '%s=%s\n' "$key" "$value"
done > "$pending_env"
ln "$pending_env" .env
