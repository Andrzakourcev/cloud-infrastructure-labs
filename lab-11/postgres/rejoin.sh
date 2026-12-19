#!/bin/sh
set -eu
. /dr/postgres/state.sh
upstream=$(writer)
[ "$upstream" != "$NODE" ] && [ "$upstream" != none ]
install_copy "$upstream"
