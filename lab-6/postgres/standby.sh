#!/bin/sh
set -eu

volume=/var/lib/postgresql/data
passfile="$volume/replication.pgpass"

# libpq читает пароль из файла, который не входит в каталог базы.
escaped_password=$(printf '%s' "$DB_REPL_PASSWORD" | sed 's/[\\:]/\\&/g')
install -m 0600 -o postgres -g postgres /dev/null "$passfile"
printf 'primary:5432:replication:techshop_repl:%s\n' "$escaped_password" > "$passfile"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    if [ -e "$PGDATA" ]; then
        echo 'Каталог реплики уже существует без PG_VERSION. Проверьте том перед повторной инициализацией.' >&2
        exit 1
    fi

    # Незавершённый бэкап остаётся отдельным от рабочего каталога PGDATA.
    staging=$(mktemp -d "$volume/basebackup.XXXXXX")
    trap 'rm -rf -- "$staging"' EXIT
    chown postgres:postgres "$staging"
    gosu postgres pg_basebackup --pgdata="$staging" --write-recovery-conf --wal-method=stream --checkpoint=fast --no-password \
        --dbname="host=primary port=5432 user=techshop_repl passfile=$passfile application_name=standby connect_timeout=3"
    mv -- "$staging" "$PGDATA"
    trap - EXIT
fi

exec gosu postgres postgres -D "$PGDATA" -c config_file=/etc/techshop/postgresql.conf
