#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ $# -ne 1 ]]; then
    echo "Usage: $0 <backup-directory>" >&2
    exit 1
fi

BACKUP_DIR="$(cd "$1" && pwd)"

set -a
source "$ROOT/.env"
set +a

PROJECT="${COMPOSE_PROJECT_NAME:-poneglyph-great-sage}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"

MONGO_RESTORE_DB="poneglyph_restore_${STAMP}"
PG_RESTORE_DB="great_sage_restore_${STAMP}"

RABBIT_RESTORE_VOLUME="${PROJECT}_restore_rabbitmq_${STAMP}"
SEAWEED_RESTORE_VOLUME="${PROJECT}_restore_seaweedfs_${STAMP}"

for file in \
    mongodb.archive.gz \
    postgres.dump \
    rabbitmq-definitions.json \
    rabbitmq-data.tar.gz \
    seaweedfs-data.tar.gz \
    manifest.txt \
    SHA256SUMS
do
    [[ -s "$BACKUP_DIR/$file" ]] || {
        echo "Missing or empty backup file: $file" >&2
        exit 1
    }
done

echo "========== VERIFY BACKUP CHECKSUMS =========="
(
    cd "$BACKUP_DIR"
    sha256sum -c SHA256SUMS
)

echo "========== VALIDATE RABBITMQ DEFINITIONS =========="
python3 - "$BACKUP_DIR/rabbitmq-definitions.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as file:
    data = json.load(file)

if not isinstance(data, dict):
    raise SystemExit("RabbitMQ definitions are not a JSON object")

print("RabbitMQ definitions JSON is valid.")
PY

echo "========== VERIFY VOLUME ARCHIVES =========="
tar -tzf "$BACKUP_DIR/rabbitmq-data.tar.gz" >/dev/null
tar -tzf "$BACKUP_DIR/seaweedfs-data.tar.gz" >/dev/null
echo "Both volume archives are readable."

echo "========== RESTORE MONGODB INTO ISOLATED DATABASE =========="
docker exec -i poneglyph-mongodb sh -lc "
    mongorestore \
      --host 127.0.0.1 \
      --username \"\$MONGO_INITDB_ROOT_USERNAME\" \
      --password \"\$MONGO_INITDB_ROOT_PASSWORD\" \
      --authenticationDatabase admin \
      --archive \
      --gzip \
      --nsFrom='poneglyph.*' \
      --nsTo='${MONGO_RESTORE_DB}.*'
" < "$BACKUP_DIR/mongodb.archive.gz"

docker exec poneglyph-mongodb sh -lc "
    mongosh --quiet \
      -u \"\$MONGO_INITDB_ROOT_USERNAME\" \
      -p \"\$MONGO_INITDB_ROOT_PASSWORD\" \
      --authenticationDatabase admin \
      --eval '
        const names = db.getSiblingDB(\"${MONGO_RESTORE_DB}\").getCollectionNames();
        print(\"Restored MongoDB collections: \" + names.length);
        if (names.length === 0) quit(2);
      '
"

echo "========== RESTORE POSTGRESQL INTO ISOLATED DATABASE =========="
docker exec great-sage-postgres sh -lc "
    createdb -U \"\$POSTGRES_USER\" '${PG_RESTORE_DB}'
"

docker exec -i great-sage-postgres sh -lc "
    pg_restore \
      --exit-on-error \
      --no-owner \
      --no-privileges \
      -U \"\$POSTGRES_USER\" \
      -d '${PG_RESTORE_DB}'
" < "$BACKUP_DIR/postgres.dump"

docker exec great-sage-postgres sh -lc "
    psql -v ON_ERROR_STOP=1 -U \"\$POSTGRES_USER\" \
      -d '${PG_RESTORE_DB}' \
      -c \"SELECT count(*) AS restored_tables
          FROM information_schema.tables
          WHERE table_schema = 'public';\"
"

echo "========== RESTORE RABBITMQ DATA INTO ISOLATED VOLUME =========="
docker volume create "$RABBIT_RESTORE_VOLUME" >/dev/null

docker run --rm \
    -v "$RABBIT_RESTORE_VOLUME:/restore" \
    -v "$BACKUP_DIR:/backup:ro" \
    alpine:3.20 \
    sh -c "tar -xzf /backup/rabbitmq-data.tar.gz -C /restore"

echo "========== RESTORE SEAWEEDFS DATA INTO ISOLATED VOLUME =========="
docker volume create "$SEAWEED_RESTORE_VOLUME" >/dev/null

docker run --rm \
    -v "$SEAWEED_RESTORE_VOLUME:/restore" \
    -v "$BACKUP_DIR:/backup:ro" \
    alpine:3.20 \
    sh -c "tar -xzf /backup/seaweedfs-data.tar.gz -C /restore"

echo
echo "========== ISOLATED RESTORE TEST COMPLETED =========="
echo "MongoDB restored database: $MONGO_RESTORE_DB"
echo "PostgreSQL restored database: $PG_RESTORE_DB"
echo "RabbitMQ restored volume: $RABBIT_RESTORE_VOLUME"
echo "SeaweedFS restored volume: $SEAWEED_RESTORE_VOLUME"
echo
echo "These isolated restore resources have been retained."
echo "The original application databases and volumes were not overwritten."
