#!/usr/bin/env bash
set -e

export SKYDB_ENDPOINTS="${SKYDB_ENDPOINTS:-tcp@0.0.0.0:2003}"
exec /usr/local/bin/skyd "$@"
