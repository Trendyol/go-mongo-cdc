#!/usr/bin/env bash
set -euo pipefail

MONGO_VERSION="${MONGO_VERSION:-8.0}"
MONGO_PORT="${MONGO_PORT:-27017}"
MONGO_CONTAINER="${MONGO_CONTAINER:-go-mongo-cdc-test}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version)
      [[ $# -ge 2 ]] || { echo "Missing value for --version" >&2; exit 1; }
      MONGO_VERSION="$2"
      shift 2
      ;;
    --port)
      [[ $# -ge 2 ]] || { echo "Missing value for --port" >&2; exit 1; }
      MONGO_PORT="$2"
      shift 2
      ;;
    --name)
      [[ $# -ge 2 ]] || { echo "Missing value for --name" >&2; exit 1; }
      MONGO_CONTAINER="$2"
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

if [[ ! "${MONGO_PORT}" =~ ^[0-9]+$ ]] || (( MONGO_PORT < 1 || MONGO_PORT > 65535 )); then
  echo "Invalid port: ${MONGO_PORT}" >&2
  exit 1
fi

cleanup_on_error() {
  echo "MongoDB initialization failed; removing container ${MONGO_CONTAINER}..." >&2
  docker logs "${MONGO_CONTAINER}" >&2 || true
  docker rm -f "${MONGO_CONTAINER}" >/dev/null 2>&1 || true
}

docker rm -f "${MONGO_CONTAINER}" >/dev/null 2>&1 || true

echo "Starting MongoDB ${MONGO_VERSION} replica set (${MONGO_CONTAINER}) on 127.0.0.1:${MONGO_PORT}..."
docker run -d \
  --name "${MONGO_CONTAINER}" \
  -p "127.0.0.1:${MONGO_PORT}:${MONGO_PORT}" \
  "mongo:${MONGO_VERSION}" \
  --replSet rs0 \
  --port "${MONGO_PORT}" \
  --bind_ip_all >/dev/null

trap cleanup_on_error ERR

echo "Waiting for MongoDB to accept connections..."
for i in $(seq 1 60); do
  if docker exec "${MONGO_CONTAINER}" mongosh --port "${MONGO_PORT}" --quiet --eval "db.adminCommand('ping').ok" >/dev/null 2>&1; then
    break
  fi
  if [[ "${i}" -eq 60 ]]; then
    echo "MongoDB failed to start within 60s" >&2
    false
  fi
  sleep 1
done

echo "Initializing single-node replica set rs0..."
docker exec "${MONGO_CONTAINER}" mongosh --port "${MONGO_PORT}" --quiet --eval "
  rs.initiate({
    _id: 'rs0',
    members: [{ _id: 0, host: 'localhost:${MONGO_PORT}' }]
  });
" >/dev/null

echo "Waiting for replica set primary election..."
for i in $(seq 1 60); do
  state=$(docker exec "${MONGO_CONTAINER}" mongosh --port "${MONGO_PORT}" --quiet --eval "try { rs.status().myState } catch (e) { 0 }" 2>/dev/null || echo 0)
  if [[ "${state}" == "1" ]]; then
    trap - ERR
    echo "MongoDB ${MONGO_VERSION} replica set rs0 is PRIMARY at mongodb://localhost:${MONGO_PORT}/?replicaSet=rs0"
    exit 0
  fi
  if [[ "${i}" -eq 60 ]]; then
    echo "MongoDB replica set did not elect primary within 60s (state=${state})" >&2
    false
  fi
  sleep 1
done
