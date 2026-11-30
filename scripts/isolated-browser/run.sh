#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 3 || ( ${2:-} != "" && ${2:-} != "--verify-only" && ${2:-} != "--smoke" && ${2:-} != "--test" ) || ( ${2:-} == "--test" && ( $# != 3 || ! ${3:-} =~ ^[A-Za-z][A-Za-z0-9_]*$ ) ) || ( ${2:-} != "--test" && $# != 1 && $# != 2 ) ]]; then
  echo "usage: $0 /tmp/clean-synthetic-snapshot [--verify-only|--smoke|--test methodName]" >&2
  exit 64
fi
script_dir="$(cd "$(dirname "$0")" && pwd)"
run_dir="$(mktemp -d /tmp/trafficgate-browser-XXXXXX)"
name="$(basename "$run_dir" | tr '[:upper:]' '[:lower:]')"
network="$name-net"
redis="$name-redis"
postgres="$name-pg"
runner="$name-runner"
image="$name:test"
cleanup() {
  docker rm -f -v "$runner" "$postgres" "$redis" >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Copy a prepared synthetic snapshot, never the live checkout or user home.
python3 - "$1" "$run_dir/project" <<'PY'
import os, pathlib, re, shutil, sys
source = pathlib.Path(sys.argv[1]).resolve(strict=True)
dest = pathlib.Path(sys.argv[2])
if not source.is_dir() or not (str(source).startswith('/tmp/') or str(source).startswith('/private/tmp/')):
    raise SystemExit('snapshot must be a prepared directory under /tmp')
for parent, dirs, files in os.walk(source, followlinks=False):
    base = pathlib.Path(parent)
    for name in dirs + files:
        p = base / name
        if p.is_symlink() or name in {'.git', '.openai', '.private', 'node_modules', '.wrangler', '.sites-runtime', '.gradle', 'build', 'dist'}:
            raise SystemExit('snapshot contains a forbidden generated, private or symlink path')
        if name == '.env' or (name.startswith('.env.') and name != '.env.example') or name in {'id_rsa', 'id_ed25519'} or name.endswith(('.key', '.pem', '.p12', '.pfx')):
            raise SystemExit('snapshot contains a forbidden secret-like file')
        if name == '.npmrc' and re.search(r'(?im)(?:_authtoken|_password|_auth|username|password)\s*=', p.read_text()):
            raise SystemExit('snapshot npm configuration contains credentials')
shutil.copytree(source, dest)
PY
cp "$script_dir/Dockerfile" "$run_dir/Dockerfile"
echo "Evidence directory: $run_dir"
docker build --tag "$image" "$run_dir" > "$run_dir/build.log" 2>&1
docker network create --internal "$network" >/dev/null
docker run -d --name "$redis" --network "$network" redis:7.4-alpine >/dev/null
docker run -d --name "$postgres" --network "container:$redis" \
  -e POSTGRES_USER=tgtest -e POSTGRES_PASSWORD=tg-synthetic-password -e POSTGRES_DB=tgtest postgres:16-alpine >/dev/null
ready=false
for _ in $(seq 1 30); do
  if docker exec "$postgres" pg_isready -U tgtest -d tgtest >/dev/null 2>&1; then ready=true; break; fi
  sleep 1
done
$ready || { echo 'isolated PostgreSQL did not start' >&2; exit 1; }
docker run -d --init --name "$runner" --network "container:$redis" --cap-drop ALL --security-opt no-new-privileges \
  --pids-limit 1024 --memory 4g \
  -e TRAFFICGATE_POSTGRES_URL=jdbc:postgresql://127.0.0.1:5432/tgtest -e TRAFFICGATE_POSTGRES_USER=tgtest \
  -e TRAFFICGATE_POSTGRES_PASSWORD=tg-synthetic-password -e TRAFFICGATE_REDIS_HOST=127.0.0.1 -e TRAFFICGATE_REDIS_PORT=6379 \
  -e TRAFFICGATE_INTEGRATION_TESTS=true -e TRAFFICGATE_BROWSER_TESTS=true -e TRAFFICGATE_MULTIPROCESS_TESTS=true \
  -e TRAFFICGATE_ISOLATED_BROWSER_TESTS=true -e TRAFFICGATE_ISOLATION_ATTESTATION=internal-container-v1 \
  -e TRAFFICGATE_CHROME_BIN=/usr/local/bin/tg5-chromium "$image" >/dev/null

[[ "$(docker network inspect "$network" --format '{{.Internal}}')" == true ]]
[[ "$(docker inspect "$runner" --format '{{len .Mounts}}')" == 0 ]]
[[ "$(docker inspect "$runner" --format '{{.HostConfig.Privileged}}')" == false ]]
[[ "$(docker inspect "$runner" --format '{{.HostConfig.Init}}')" == true ]]
[[ "$(docker inspect "$runner" --format '{{.Config.User}}')" == '12001:12001' ]]
redis_id="$(docker inspect "$redis" --format '{{.Id}}')"
[[ "$(docker inspect "$runner" --format '{{.HostConfig.NetworkMode}}')" == "container:$redis_id" ]]
[[ "$(docker inspect "$postgres" --format '{{.HostConfig.NetworkMode}}')" == "container:$redis_id" ]]
[[ "$(docker inspect "$runner" --format '{{json .HostConfig.CapDrop}}')" == '["ALL"]' ]]
[[ "$(docker inspect "$runner" --format '{{json .HostConfig.SecurityOpt}}')" == '["no-new-privileges"]' ]]
for container in "$redis" "$postgres"; do
  docker inspect "$container" --format '{{json .NetworkSettings.Ports}}' | python3 -c 'import json,sys; p=json.load(sys.stdin) or {}; sys.exit(any(bool(v) for v in p.values()))'
  docker inspect "$container" --format '{{json .Mounts}}' | python3 -c 'import json,sys; mounts=json.load(sys.stdin); sys.exit(any(m["Type"] != "volume" or m["Destination"] not in ("/data", "/var/lib/postgresql/data") for m in mounts))'
done
docker inspect "$runner" --format 'network={{.HostConfig.NetworkMode}} caps={{json .HostConfig.CapDrop}} security={{json .HostConfig.SecurityOpt}} mounts={{json .Mounts}}' > "$run_dir/isolation.log"
docker exec -i "$runner" node >> "$run_dir/isolation.log" <<'JS'
const fs = require('node:fs'), os = require('node:os'), net = require('node:net');
const allowed = new Set(['PATH','HOME','HOSTNAME','PWD','TMPDIR','NODE_VERSION','YARN_VERSION','GRADLE_USER_HOME',
  'CLOUDFLARE_CF_FETCH_ENABLED','WRANGLER_SEND_METRICS','TRAFFICGATE_POSTGRES_URL','TRAFFICGATE_POSTGRES_USER',
  'TRAFFICGATE_POSTGRES_PASSWORD','TRAFFICGATE_REDIS_HOST','TRAFFICGATE_REDIS_PORT','TRAFFICGATE_INTEGRATION_TESTS',
  'TRAFFICGATE_BROWSER_TESTS','TRAFFICGATE_MULTIPROCESS_TESTS','TRAFFICGATE_ISOLATED_BROWSER_TESTS',
  'TRAFFICGATE_ISOLATION_ATTESTATION','TRAFFICGATE_CHROME_BIN']);
const unexpected = Object.keys(process.env).filter(name => !allowed.has(name));
const paths = ['/var/run/docker.sock','/run/docker.sock','/tmp/.X11-unix','/Users','/run/host-services','/run/desktop/mnt/host','/mnt/host'].filter(p => fs.existsSync(p));
const runUser = fs.existsSync('/run/user') ? fs.readdirSync('/run/user') : [];
console.log(JSON.stringify({platform:process.platform,uid:process.getuid(),home:os.homedir(),unexpectedEnvNames:unexpected,unexpectedPaths:paths,runUserEntries:runUser}));
if (process.platform !== 'linux' || process.getuid() === 0 || os.homedir() !== '/home/tgtest' || unexpected.length || paths.length || runUser.length) process.exit(1);
const socket = net.createConnection({host:'192.0.2.1',port:443}); socket.setTimeout(1500);
socket.on('connect',()=>{console.error('unexpected egress');socket.destroy();process.exitCode=1});
socket.on('error',error=>{console.log('egress result:',error.code); if (!['ENETUNREACH','EHOSTUNREACH'].includes(error.code)) process.exitCode=1});
socket.on('timeout',()=>{console.log('egress blocked: timeout');socket.destroy()});
JS
cat "$run_dir/isolation.log"
if [[ ${2:-} == '--verify-only' ]]; then echo 'Isolation verified; browser not started.'; exit 0; fi

docker exec "$runner" /usr/bin/chromium --version | tee "$run_dir/chromium-version.txt"
test_filter='*WaitingBrowserIntegrationTest'
if [[ ${2:-} == '--smoke' ]]; then test_filter='*WaitingBrowserIntegrationTest.administratorCanSeeQueueCountsAndRefreshThem'; fi
if [[ ${2:-} == '--test' ]]; then test_filter="*WaitingBrowserIntegrationTest.${3}"; fi
set +e
docker exec "$runner" ./gradlew --offline --no-daemon test --tests "$test_filter" > "$run_dir/tests.log" 2>&1
status=$?
set -e
docker cp "$runner:/work/build/test-results/test" "$run_dir/test-results" >/dev/null 2>&1 || true
tail -35 "$run_dir/tests.log"
echo "Evidence directory: $run_dir"
exit "$status"
