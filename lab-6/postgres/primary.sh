#!/bin/sh
set -eu

if [ -e /lab-control/primary.fenced ]; then
    echo 'ЛР6: старый primary заблокирован после переключения' >&2
    exit 1
fi

exec docker-entrypoint.sh postgres -c config_file=/etc/techshop/postgresql.conf
