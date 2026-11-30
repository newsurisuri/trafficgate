#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "$0")" && pwd)"
repo_root="$(cd "$script_dir/.." && pwd)"
suffix="$(date +%s)-$$-${RANDOM}"
postgres="trafficgate-eta-pg-$suffix"
redis="trafficgate-eta-redis-$suffix"
password='tg-synthetic-password'

cleanup() {
  docker rm -f "$postgres" "$redis" >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

docker run -d --rm --label trafficgate.harness=eta-test --name "$postgres" \
  -e POSTGRES_USER=tgtest -e "POSTGRES_PASSWORD=$password" -e POSTGRES_DB=tg_eta_test \
  -p 127.0.0.1::5432 postgres:16-alpine >/dev/null
docker run -d --rm --label trafficgate.harness=eta-test --name "$redis" \
  -p 127.0.0.1::6379 redis:7.4-alpine >/dev/null

pg_port="$(docker port "$postgres" 5432/tcp | sed 's/.*://')"
redis_port="$(docker port "$redis" 6379/tcp | sed 's/.*://')"
ready=false
for _ in $(seq 1 60); do
  if docker exec "$postgres" pg_isready -U tgtest -d tg_eta_test >/dev/null 2>&1 \
      && docker exec "$redis" redis-cli ping 2>/dev/null | rg -q '^PONG$'; then
    ready=true
    break
  fi
  sleep 1
done
if [[ "$ready" != true ]]; then
  echo 'disposable PostgreSQL 16 / Redis 7.4 containers did not become ready' >&2
  exit 1
fi

echo "Disposable ETA services: postgres=127.0.0.1:$pg_port redis=127.0.0.1:$redis_port"
cd "$repo_root"
TRAFFICGATE_POSTGRES_URL="jdbc:postgresql://127.0.0.1:$pg_port/tg_eta_test" \
TRAFFICGATE_POSTGRES_USER=tgtest TRAFFICGATE_POSTGRES_PASSWORD="$password" \
TRAFFICGATE_REDIS_HOST=127.0.0.1 TRAFFICGATE_REDIS_PORT="$redis_port" \
TRAFFICGATE_INTEGRATION_TESTS=true TRAFFICGATE_ETA_SCALE_TESTS=true \
  ./gradlew --no-daemon test --rerun-tasks \
    --tests '*QueueEtaScaleIntegrationTest' \
    --tests '*QueueCoordinatorIntegrationTest.etaSnapshotTracksCapacityAndActiveDeadlineDistributionWithoutCrossTenantRows'
