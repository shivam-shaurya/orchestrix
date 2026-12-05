#!/bin/sh
# One-command local demo: builds and starts PostgreSQL, the orchestrator, three workers and the
# console with Docker Compose, then prints the console URL.
#
#   ./scripts/demo.sh          start (creates .env with random secrets on first use)
#   ./scripts/demo.sh stop     stop the containers (data is kept)
#   ./scripts/demo.sh reset    stop and delete the database volume
#
# Everything binds to 127.0.0.1 only. Workloads are synthetic. Nothing is deployed anywhere.
set -eu
cd "$(dirname "$0")/.."

if ! command -v docker >/dev/null 2>&1 && [ -x /Applications/Docker.app/Contents/Resources/bin/docker ]; then
  PATH="/Applications/Docker.app/Contents/Resources/bin:$PATH"   # Docker Desktop on macOS without CLI on PATH
  export PATH
fi
command -v docker >/dev/null 2>&1 || { echo "docker not found: install Docker Desktop or Docker Engine with Compose v2" >&2; exit 1; }
docker info >/dev/null 2>&1 || { echo "the Docker daemon is not running" >&2; exit 1; }

case "${1:-up}" in
  stop)  docker compose stop; exit 0 ;;
  reset) docker compose down -v; exit 0 ;;
  up) ;;
  *) echo "usage: $0 [up|stop|reset]" >&2; exit 2 ;;
esac

if [ ! -f .env ]; then
  # First run: random local secrets, readable only by you. An existing .env is never touched.
  umask 077
  pw=$(LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c 32)
  token=$(LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c 48)
  sed -e "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$pw/" \
      -e "s/^ORCHESTRIX_WORKER_TOKEN=.*/ORCHESTRIX_WORKER_TOKEN=$token/" .env.example > .env
  echo "created .env with random local secrets"
fi

docker compose up --build -d

ui=$(docker compose port ui 8080 2>/dev/null | tail -1)
url="http://${ui:-127.0.0.1:3000}"
printf "waiting for %s " "$url"
i=0
until curl -fsS -o /dev/null "$url/actuator/health" 2>/dev/null; do
  i=$((i + 1))
  if [ "$i" -gt 180 ]; then
    echo; echo "not healthy after 3 minutes; see: docker compose ps; docker compose logs orchestrator" >&2; exit 1
  fi
  printf "."; sleep 1
done
echo
echo "Orchestrix console: $url"
echo "  guided demo: start a recovery-demo run, open it, press 'Crash worker' on the payment's worker"
echo "  API: ${url}/openapi.yaml    stop: $0 stop    delete data: $0 reset"
