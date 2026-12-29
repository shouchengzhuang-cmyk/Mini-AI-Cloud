#!/usr/bin/env bash
# Run integration tests against new, disposable local services only.
set -euo pipefail
cd "$(dirname "$0")/.."

pg=""
rd=""
cleanup() {
  if [[ -n "$pg" ]]; then docker stop "$pg" >/dev/null; fi
  if [[ -n "$rd" ]]; then docker stop "$rd" >/dev/null; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# A remote Docker daemon would forward these ports on the wrong host.
endpoint="${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}"
[[ "$endpoint" == unix://* ]] || { echo 'Use a local Unix Docker socket.' >&2; exit 1; }
export POSTGRES_PASSWORD
POSTGRES_PASSWORD=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
pg=$(docker run --rm -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD \
  -e POSTGRES_DB=task_platform -e POSTGRES_USER=task postgres:16-alpine)
rd=$(docker run --rm -d -p 127.0.0.1::6379 redis:7.4-alpine)

pg_addr=$(docker port "$pg" 5432/tcp)
rd_addr=$(docker port "$rd" 6379/tcp)
[[ "$pg_addr" =~ ^127\.0\.0\.1:[0-9]+$ && "$rd_addr" =~ ^127\.0\.0\.1:[0-9]+$ ]]
export LIVE_DATABASE_URL="postgresql+asyncpg://task:$POSTGRES_PASSWORD@$pg_addr/task_platform"
export LIVE_REDIS_URL="redis://$rd_addr/0"
export DATABASE_URL="$LIVE_DATABASE_URL" REDIS_URL="$LIVE_REDIS_URL"
unset POSTGRES_PASSWORD
for _ in {1..60}; do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U task -d task_platform >/dev/null &&
     docker exec "$rd" redis-cli ping | grep -q PONG; then
    uv run --locked alembic upgrade head
    if (( $# == 0 )); then set -- -m integration; fi
    uv run --locked pytest "$@"
    exit 0
  fi
  sleep 1
done
echo 'Disposable services did not start in 60 seconds.' >&2
exit 1
