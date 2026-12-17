#!/usr/bin/env bash
# The 72-hour soak per database before GA (plan task 7.2; README.md). Starts a throwaway database container, runs the
# stress suite against it for 72 hours with 3 clients, one never killed, and server restarts, then removes the container.
#
#   tests/KopiQueue.StressTests/soak.sh postgres|sqlserver [more options for the runner, which win over these]
#
# Needs Docker and the .NET SDK; runs in Git Bash on Windows too. Touches no other database or container. The report is
# soak-<database>-<date>.md in the current folder, rewritten at every check, so it shows the progress so far. Progress
# lines go to standard error. Ends with the runner's exit code: 0 if every invariant held. Commit first: the report names
# the commit it was built from, with "-dirty" if tracked files had other changes.
set -euo pipefail

db=${1:-}
case $db in
  postgres | sqlserver) shift ;;
  *) echo "usage: $0 postgres|sqlserver [runner options]" >&2; exit 2 ;;
esac

root=$(cd "$(dirname "$0")/../.." && pwd)
name="kopi-soak-$db-$(date +%Y%m%d%H%M%S)"
password="Kopi_Soak_$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')_9"
report="soak-$db-$(date +%Y-%m-%d).md"

cleanup() { docker rm -f "$name" > /dev/null 2>&1 || true; }
trap cleanup EXIT

# Starts the container on a free port: start_container <port in the container> <docker create's arguments...>. The port is
# chosen here, not by Docker (-p 127.0.0.1::5432), because Docker picks a new one each time the container starts, and the
# run restarts it. It is below the ports that systems give outgoing connections (32768 and up on Linux, 49152 on Windows
# and macOS), so that none takes it while the container is down. A port in use is tried again with another one.
start_container() {
  local inner=$1 error attempt
  shift
  for attempt in 1 2 3 4 5 6 7 8 9 10; do
    port=$((20000 + RANDOM % 10000))
    docker create --name "$name" -p "127.0.0.1:$port:$inner" "$@" > /dev/null
    if error=$(docker start "$name" 2>&1); then return 0; fi
    docker rm -f "$name" > /dev/null
    case $error in
      *"port is already allocated"* | *"address already in use"* | *[Pp]"orts are not available"*) ;;
      *) break ;;
    esac
  done
  echo "Couldn't start the container: $error" >&2
  return 1
}

if [ "$db" = postgres ]; then
  start_container 5432 -e POSTGRES_PASSWORD="$password" postgres:18 -c max_connections=400
  export KOPI_TEST_PG="Host=127.0.0.1;Port=$port;Username=postgres;Password=$password;Database=postgres"
else
  start_container 1433 -e ACCEPT_EULA=Y -e "MSSQL_SA_PASSWORD=$password" mcr.microsoft.com/mssql/server:2022-latest
  export KOPI_TEST_MSSQL="Server=127.0.0.1,$port;User Id=sa;Password=$password;TrustServerCertificate=true;Encrypt=true"
fi

echo "Container $name on port $port; the report goes to $report" >&2
dotnet build "$root/tests/KopiQueue.StressTests" -c Release -v quiet -nologo > /dev/null
set +e
dotnet "$root/tests/KopiQueue.StressTests/bin/Release/net10.0/KopiQueue.StressTests.dll" run "$db" \
  --duration 72h --nodes 3 --steady 1 --docker "$name" --restart-every 20m --report "$report" "$@" > /dev/null
code=$?
set -e
echo "The run ended with exit code $code; see $report" >&2
exit $code
