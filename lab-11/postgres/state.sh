#!/bin/sh
volume=/var/lib/postgresql/data
passfile="$volume/replication.pgpass"

writer() {
    cat /state/writer
}

prepare_passfile() {
    escaped=$(printf '%s' "$DB_REPL_PASSWORD" | sed 's/[\\:]/\\&/g')
    temp=$(mktemp "$volume/passfile.XXXXXX")
    printf '*:5432:replication:techshop_repl:%s\n' "$escaped" > "$temp"
    chown postgres:postgres "$temp"
    chmod 0600 "$temp"
    mv -f -- "$temp" "$passfile"
}

install_copy() {
    upstream=$1
    case "$upstream" in db-a|db-b|db-dr) ;; *) return 1 ;; esac
    [ "$upstream" != "$NODE" ] || return 1
    prepare_passfile
    stage=$(mktemp -d "$volume/copy.XXXXXX")
    trap 'rm -rf -- "${stage:?}"' EXIT
    chown postgres:postgres "$stage"
    gosu postgres pg_basebackup --pgdata="$stage" --write-recovery-conf --wal-method=stream \
        --checkpoint=fast --no-password \
        --dbname="host=$upstream port=5432 user=techshop_repl passfile=$passfile application_name=$NODE connect_timeout=3" || return 1
    # Синхронный кандидат источника не действует на узле после повышения.
    sed -i '/^synchronous_standby_names[[:space:]]*=/d' "$stage/postgresql.auto.conf"
    test -s "$stage/PG_VERSION" && test -f "$stage/standby.signal" || return 1
    pointer=$(mktemp "$volume/pointer.XXXXXX")
    printf '%s\n' "${stage##*/}" > "$pointer"
    mv -f -- "$pointer" "$volume/active"
    trap - EXIT
    echo "$NODE получил копию от $upstream"
}
