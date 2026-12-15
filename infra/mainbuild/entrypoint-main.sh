#!/bin/sh
# Based on apache/iceberg docker/iceberg-rest-fixture/entrypoint.sh at the pinned
# main commit, which consumes `libs/*` rather than a single shaded jar.
#
# Our only change: the Postgres JDBC driver is dropped into the same libs/ directory,
# so the classpath glob picks it up and no classpath surgery is needed at all.
set -eu

CLASSPATH="libs/*"

if [ -n "${LOG_CONFIG_DIR:-}" ]; then
  CLASSPATH="${LOG_CONFIG_DIR}:${CLASSPATH}"
fi

set -- java
if [ -n "${LOG_LEVEL:-}" ]; then
  set -- "$@" "-Dorg.slf4j.simpleLogger.defaultLogLevel=${LOG_LEVEL}"
fi

exec "$@" -cp "$CLASSPATH" org.apache.iceberg.rest.RESTCatalogServer
