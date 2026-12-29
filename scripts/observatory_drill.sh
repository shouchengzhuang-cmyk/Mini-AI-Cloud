#!/usr/bin/env bash
# Only ephemeral, isolated containers. No host ports, daemon socket mounts or image pulls.
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-evidence}" in
  evidence|pause|kill|incident|partition) ;;
  *) echo "Usage: $0 [evidence|pause|kill|incident|partition]" >&2; exit 2 ;;
esac
network="obs-$(cat /proc/sys/kernel/random/uuid)"
docker network create --internal "$network" >/dev/null
ids=()
cleanup() {
  for id in "${ids[@]}"; do docker rm -fv "$id" >/dev/null 2>&1 || true; done
  docker network rm "$network" >/dev/null
}
trap cleanup EXIT
launch() {
  local alias="$1"
  shift
  ids+=("$(docker run -d --pull never --network "$network" --network-alias "$alias" "$@")")
  test -n "${ids[-1]}"
}
launch drill-db -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=drill postgres:16-alpine
launch drill-cache redis:7.4-alpine redis-server --appendonly yes --appendfsync always
cache="${ids[-1]}"
launch mini --workdir /tmp --entrypoint sleep "${MINI_DRILL_IMAGE:-mini-ai-cloud:local}" infinity
app="${ids[-1]}"
tar cf - --exclude='__pycache__' --exclude='*.pyc' api core models repositories scheduler worker scripts/__init__.py scripts/observatory_*drill.py scripts/review_orphans.py scripts/observatory_metrics.py |
  docker exec -i "$app" tar xf -
for _ in {1..100}; do
  if docker exec "${ids[0]}" pg_isready -h 127.0.0.1 -U postgres -d drill >/dev/null; then break; fi
  sleep 0.2
done
invoke() {
  docker exec -e MINI_ISOLATED_DRILL=1 -e MINI_BENCH_REVERSE="${MINI_BENCH_REVERSE:-0}" "$app" python -m scripts.observatory_evidence_drill "$@"
}
final_run() {
  docker exec -e MINI_ISOLATED_DRILL=1 "$app" python -m scripts.observatory_final_drill "$@"
}
if [[ "${1:-evidence}" == incident ]]; then
  final_run init
elif [[ "${1:-evidence}" == partition ]]; then
  final_run seed
  docker network disconnect "$network" "$cache"
  failed=0
  task="$(final_run abort)" || failed=$?
  test "$failed" = 23
  final_run partition
  docker network connect --alias drill-cache "$network" "$cache"
  final_run return "$task"
elif [[ "${1:-evidence}" == evidence ]]; then
  invoke publish
  docker restart "$cache" >/dev/null
  invoke verify
else
  docker exec -e MINI_ISOLATED_DRILL=1 "$app" python -m scripts.observatory_recovery_drill "$1"
fi
