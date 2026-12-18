#!/usr/bin/env bash
set -euo pipefail

MONGO_CONTAINER="${MONGO_CONTAINER:-go-mongo-cdc-test}"

while [[ $# -gt 0 ]]; do
  case "$1" in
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

docker rm -f "${MONGO_CONTAINER}" >/dev/null 2>&1 || true
echo "Stopped and removed ${MONGO_CONTAINER}"
