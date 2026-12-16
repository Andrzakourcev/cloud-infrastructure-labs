#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

require_stopped_primary() {
    running_primary=$(docker compose ps -q --status running primary)
    if [ -n "$running_primary" ]; then
        echo 'Сначала остановите primary ЛР6.' >&2
        exit 1
    fi
}

require_stopped_primary
docker compose exec -T standby touch /lab-control/primary.fenced
require_stopped_primary
docker compose exec -T standby sh -eu -c '
    if [ "$(gosu postgres psql -X -At -d techshop -c "SELECT pg_is_in_recovery()")" = t ]; then
        gosu postgres pg_ctl -D "$PGDATA" promote -w -t 25
    fi
    [ "$(gosu postgres psql -X -At -d techshop -c "SELECT pg_is_in_recovery()")" = f ]
'
docker compose -f docker-compose.yml -f failover.yml up -d --no-deps --force-recreate api
