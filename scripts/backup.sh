#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

set -a
source "$ROOT/.env"
set +a

PROJECT="${COMPOSE_PROJECT_NAME:-poneglyph-great-sage}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
BACKUP_DIR="${BACKUP_ROOT:-$ROOT/backups}/$STAMP"

mkdir -p "$BACKUP_DIR"
BACKUP_DIR="$(cd "$BACKUP_DIR" && pwd)"

stopped=0

restart_services() {
    if [[ "$stopped" == "1" ]]; then
        echo "Restarting RabbitMQ and SeaweedFS..."
        docker compose start rabbitmq seaweedfs
        stopped=0
    fi
}

trap restart_services EXIT

volume_for() {
    local logical_name="$1"
    local volume

    volume="$(docker volume ls -q \
        --filter "label=com.docker.compose.project=$PROJECT" \
        --filter "label=com.docker.compose.volume=$logical_name")"

    if [[ -z "$volume" ]]; then
        echo "Cannot find Docker volume: $logical_name" >&2
        return 1
    fi

    printf '%s' "$volume"
}

archive_volume() {
    local volume="$1"
    local filename="$2"

    docker run --rm \
        -v "$volume:/source:ro" \
        -v "$BACKUP_DIR:/backup" \
        alpine:3.20 \
        sh -c "tar -czf '/backup/$filename' -C /source ."
}

echo "Backup destination: $BACKUP_DIR"

echo "Backing up MongoDB..."
docker exec poneglyph-mongodb sh -lc '
    mongodump \
      --host 127.0.0.1 \
      --username "$MONGO_INITDB_ROOT_USERNAME" \
      --password "$MONGO_INITDB_ROOT_PASSWORD" \
      --authenticationDatabase admin \
      --db poneglyph \
      --readPreference primary \
      --archive \
      --gzip
' > "$BACKUP_DIR/mongodb.archive.gz"

echo "Backing up PostgreSQL..."
docker exec great-sage-postgres sh -lc '
    pg_dump \
      -U "$POSTGRES_USER" \
      -d "$POSTGRES_DB" \
      -Fc
' > "$BACKUP_DIR/postgres.dump"

echo "Exporting RabbitMQ definitions..."
docker exec poneglyph-rabbitmq \
    rabbitmqctl export_definitions /tmp/rabbitmq-definitions.json

docker cp \
    poneglyph-rabbitmq:/tmp/rabbitmq-definitions.json \
    "$BACKUP_DIR/rabbitmq-definitions.json"

docker exec poneglyph-rabbitmq \
    rm -f /tmp/rabbitmq-definitions.json

RABBIT_VOLUME="$(volume_for rabbitmq_data)"
SEAWEED_VOLUME="$(volume_for seaweedfs_data)"

echo "Stopping RabbitMQ and SeaweedFS for consistent volume archives..."
docker compose stop rabbitmq seaweedfs
stopped=1

echo "Archiving RabbitMQ persistent data..."
archive_volume "$RABBIT_VOLUME" rabbitmq-data.tar.gz

echo "Archiving SeaweedFS document storage..."
archive_volume "$SEAWEED_VOLUME" seaweedfs-data.tar.gz

echo "Restarting services..."
restart_services

echo "Waiting for services to become healthy..."
for service in rabbitmq seaweedfs; do
    container="$(docker compose ps -q "$service")"

    for attempt in $(seq 1 60); do
        status="$(docker inspect "$container" \
            --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}')"

        [[ "$status" == "healthy" ]] && break
        [[ "$status" == "unhealthy" ]] && {
            echo "$service became unhealthy" >&2
            exit 1
        }

        sleep 2
    done

    if [[ "$status" != "healthy" ]]; then
        echo "$service did not become healthy: $status" >&2
        exit 1
    fi
done

cat > "$BACKUP_DIR/manifest.txt" <<MANIFEST
Backup timestamp UTC: $STAMP
MongoDB database: poneglyph
PostgreSQL database: ${POSTGRES_DB}
RabbitMQ definitions: rabbitmq-definitions.json
RabbitMQ persistent volume: rabbitmq-data.tar.gz
SeaweedFS persistent volume: seaweedfs-data.tar.gz

MongoDB and PostgreSQL use logical database dumps.
RabbitMQ and SeaweedFS volume archives were made while their
services were stopped.
MANIFEST

(
    cd "$BACKUP_DIR"
    sha256sum \
        mongodb.archive.gz \
        postgres.dump \
        rabbitmq-definitions.json \
        rabbitmq-data.tar.gz \
        seaweedfs-data.tar.gz \
        manifest.txt > SHA256SUMS
)

echo
echo "Backup completed successfully:"
echo "$BACKUP_DIR"
du -h "$BACKUP_DIR"/*
