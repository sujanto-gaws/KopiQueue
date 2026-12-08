#!/usr/bin/env bash
# The 72-hour soak per database before GA (plan task 7.2; README.md). Starts a throwaway database container, runs the
# stress suite against it for 72 hours with 3 clients, one never killed, and server restarts, then removes the container.
#
#   tests/KopiQueue.StressTests/soak.sh postgres|sqlserver [more options for the runner, which win over these]
#
# Needs Docker and the .NET SDK; runs in Git Bash on Windows too. Touches no other database or container. The report is
# soak-<database>-<date>.md in the current folder, rewritten at every check, so it shows the progress so far. Progress
# lines go to standard error. Ends with the runner's exit code: 0 if every invariant held.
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

# A free port, so a soak of each database can run at once.
if [ "$db" = postgres ]; then
  docker run -d --name "$name" -e POSTGRES_PASSWORD="$password" -p 127.0.0.1::5432 postgres:18 -c max_connections=400 > /dev/null
  port=$(docker port "$name" 5432/tcp | head -1 | sed 's/.*://')
  export KOPI_TEST_PG="Host=127.0.0.1;Port=$port;Username=postgres;Password=$password;Database=postgres"
else
  docker run -d --name "$name" -e ACCEPT_EULA=Y -e "MSSQL_SA_PASSWORD=$password" -p 127.0.0.1::1433 mcr.microsoft.com/mssql/server:2022-latest > /dev/null
  port=$(docker port "$name" 1433/tcp | head -1 | sed 's/.*://')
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
