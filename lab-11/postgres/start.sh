#!/bin/sh
set -eu
. /dr/postgres/state.sh

owner=$(writer)
if [ "$owner" = "$NODE" ]; then
    # db-a создаёт кластер только при первой инициализации.
    copy=$(cat "$volume/active" 2>/dev/null || echo pgdata)
    export PGDATA="$volume/$copy"
    if [ -f "$PGDATA/standby.signal" ]; then
        echo 'Выбранный primary всё ещё в recovery.' >&2
        exit 1
    fi
    if [ ! -s "$PGDATA/PG_VERSION" ] && { [ "$NODE" != db-a ] || [ -e "$volume/active" ]; }; then
        echo 'У выбранного primary отсутствуют данные.' >&2
        exit 1
    fi
    exec docker-entrypoint.sh postgres -c config_file=/dr/postgres/postgresql.conf
fi

if [ ! -f "$volume/active" ] && [ ! -e "$volume/pgdata/PG_VERSION" ]; then
    for attempt in $(seq 1 36); do
        owner=$(writer)
        if [ "$owner" != none ] && PGPASSWORD="$DB_MONITOR_PASSWORD" PGCONNECT_TIMEOUT=1 psql -X -Atq -h "$owner" -U techshop_monitor -d techshop -c "SELECT 1" >/dev/null 2>&1; then
            if (set -eu; install_copy "$owner"); then
                break
            fi
        fi
        sleep 2
    done
fi

copy=$(cat "$volume/active" 2>/dev/null || echo pgdata)
export PGDATA="$volume/$copy"
if [ ! -s "$PGDATA/PG_VERSION" ] || [ ! -f "$PGDATA/standby.signal" ]; then
    echo "$NODE заблокирован. Перед запуском нужна копия действующего primary." >&2
    exit 1
fi
exec gosu postgres postgres -D "$PGDATA" -c config_file=/dr/postgres/postgresql.conf
