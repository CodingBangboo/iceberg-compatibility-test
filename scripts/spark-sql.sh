#!/usr/bin/env bash
# Open spark-sql in the running client container, wired to the REST catalog.
#
# Usage:
#   scripts/spark-sql.sh                       # interactive shell
#   scripts/spark-sql.sh -e "SHOW NAMESPACES"  # one-shot
#
# The Iceberg client release comes from infra/compose/.env, so this always uses the
# release the stack was started with. Catalog config is passed per invocation on
# purpose: there is no spark-defaults.conf, so a stale default can never silently
# define the actor under test.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$REPO/infra/compose/.env"

[ -f "$ENV_FILE" ] || { echo "no $ENV_FILE -- run 'iceberg-compat render-env' first" >&2; exit 2; }
# shellcheck disable=SC1090
CLIENT="$(grep -E '^ICEBERG_CLIENT_VERSION=' "$ENV_FILE" | cut -d= -f2)"
PROJECT="$(grep -E '^COMPOSE_PROJECT_NAME=' "$ENV_FILE" | cut -d= -f2)"
CONTAINER="${PROJECT:-icebergcompat}-spark"

MANIFEST="$REPO/infra/jars/$CLIENT/MANIFEST.json"
[ -f "$MANIFEST" ] || { echo "no jars for $CLIENT -- run 'iceberg-compat fetch-jars $CLIENT'" >&2; exit 2; }
JARS="$(python3 -c "
import json,sys
m=json.load(open('$MANIFEST'))
print(','.join(f\"/opt/iceberg-jars/$CLIENT/{j['file']}\" for j in m['jars']))
")"

# Allocate a TTY only when there is one, so the script works both interactively and
# from CI or a non-interactive shell.
TTY_FLAGS=(-i)
[ -t 0 ] && [ -t 1 ] && TTY_FLAGS=(-i -t)

docker exec "${TTY_FLAGS[@]}" "$CONTAINER" /opt/spark/bin/spark-sql \
  --master 'local[*]' \
  --jars "$JARS" \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.ic=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.ic.type=rest \
  --conf spark.sql.catalog.ic.uri=http://rest:8181 \
  --conf spark.sql.catalog.ic.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.ic.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.ic.s3.endpoint=http://object-store:9000 \
  --conf spark.sql.catalog.ic.s3.path-style-access=true \
  --conf spark.sql.defaultCatalog=ic \
  --conf spark.ui.enabled=false \
  --conf spark.sql.catalogImplementation=in-memory \
  "$@"
