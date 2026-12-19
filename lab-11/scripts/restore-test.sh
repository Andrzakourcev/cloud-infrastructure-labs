#!/bin/sh
set -eu
name=${1:-}
[ -n "$name" ] || read -r backup_timestamp name < /backups/latest
printf '%s\n' "$name" | grep -Eq '^techshop-[0-9]{8}T[0-9]{6}Z\.dump$'

archive="/backups/$name"
test -s "$archive"
pg_restore --list "$archive" >/dev/null
started=$(date +%s%N)
data_dir=/var/lib/postgresql/data/test
mkdir -p "$data_dir"
chown postgres:postgres "$data_dir"
trap 'gosu postgres pg_ctl -D "$data_dir" stop -m immediate >/dev/null 2>&1 || true' EXIT

gosu postgres initdb -D "$data_dir" --auth-local=peer --auth-host=scram-sha-256 --locale=C.UTF-8 >/dev/null
gosu postgres pg_ctl -D "$data_dir" -o "-c listen_addresses=''" -l "$data_dir/server.out" -w start >/dev/null
gosu postgres createdb techshop_restore
# Root opens the 0600 archive. PostgreSQL restores it through standard input.
gosu postgres pg_restore --exit-on-error --single-transaction --no-owner --no-acl --dbname=techshop_restore < "$archive"

gosu postgres psql -X -At -d techshop_restore <<'SQL'
SELECT json_build_object(
   'products', (SELECT count(*) FROM products),
   'orders', (SELECT count(*) FROM orders),
   'order_ids', (SELECT coalesce(json_agg(order_id ORDER BY created_at, order_id), '[]'::json) FROM orders)
);
SQL
bytes=$(wc -c < "$archive" | tr -d ' ')
elapsed=$((($(date +%s%N) - started) / 1000000))
printf 'restore_ok file=%s bytes=%s elapsed_ms=%s\n' "$name" "$bytes" "$elapsed"
