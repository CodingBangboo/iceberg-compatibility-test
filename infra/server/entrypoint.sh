#!/bin/sh
# Based on apache/iceberg docker/iceberg-rest-fixture/entrypoint.sh.
#
# One deliberate change: the JDBC driver directory is prepended to the classpath.
# Upstream hardcodes CLASSPATH="iceberg-rest-adapter.jar" and bundles only
# sqlite-jdbc, with no extension point, so a durable Postgres backend is impossible
# without this. Everything else is kept identical to upstream.
set -eu

CLASSPATH="/usr/lib/iceberg-rest/drivers/*:iceberg-rest-adapter.jar"

if [ -n "${LOG_CONFIG_DIR:-}" ]; then
  CLASSPATH="${LOG_CONFIG_DIR}:${CLASSPATH}"
fi

set -- java
if [ -n "${LOG_LEVEL:-}" ]; then
  set -- "$@" "-Dorg.slf4j.simpleLogger.defaultLogLevel=${LOG_LEVEL}"
fi

exec "$@" -cp "$CLASSPATH" org.apache.iceberg.rest.RESTCatalogServer
