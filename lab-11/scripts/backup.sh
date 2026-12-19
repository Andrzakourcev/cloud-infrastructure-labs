#!/bin/sh
set -eu

backup() {
    writer=$(cat /state/writer)
    case "$writer" in db-a|db-b|db-dr) ;; *) return 1 ;; esac
    stamp=$(date -u +%Y%m%dT%H%M%SZ)
    raw=$(mktemp /backups/.pending.XXXXXX)
    stamp_file=$(mktemp /backups/.stamp.XXXXXX)
    trap 'rm -f -- "$raw" "$stamp_file"' EXIT
    capture_time=$(date +%s)
    target="/backups/techshop-$stamp.dump"

    # Только один процесс делает снимок одновременно. Тайм-аут ограничивает опыт.
    export PGPASSWORD="$DB_READ_PASSWORD" PGCONNECT_TIMEOUT=3
    timeout 90s pg_dump -h "$writer" -U techshop_reader -d techshop \
        --no-owner --no-acl --format=custom --file="$raw"
    test -s "$raw"
    toc=$(pg_restore --list "$raw")
    printf '%s\n' "$toc" | grep -q 'TABLE DATA public orders'
    printf '%s\n' "$toc" | grep -q 'TABLE DATA public products'
    mv -f -- "$raw" "$target"
    printf '%s %s\n' "$capture_time" "${target##*/}" > "$stamp_file"
    chmod 0644 "$stamp_file"
    mv -f -- "$stamp_file" /backups/latest

    find /backups -maxdepth 1 -type f -name 'techshop-*.dump' -mmin +1440 -delete
    bytes=$(wc -c < "$target" | tr -d ' ')
    elapsed=$(($(date +%s) - capture_time))
    printf 'backup_ok utc=%s writer=%s file=%s bytes=%s elapsed_seconds=%s\n' \
        "$stamp" "$writer" "${target##*/}" "$bytes" "$elapsed"
}

case "${1:-}" in
    once) flock -w 110 /backups/.lock sh "$0" locked ;;
    locked) backup ;;
    schedule)
        until sh "$0" once; do
            echo 'backup_retry: ждём готовности PostgreSQL' >&2
            sleep 3
        done
        while sleep 300; do
            if ! sh "$0" once; then
                echo 'backup_failed: повторим через минуту' >&2
                sleep 60
                sh "$0" once || echo 'backup_retry_failed' >&2
            fi
        done
        ;;
    *) exit 2 ;;
esac
