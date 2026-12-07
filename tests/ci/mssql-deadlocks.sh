#!/bin/sh
# Reports the deadlocks SQL Server recorded during a CI job (#229). The system_health session, on by default, records
# every deadlock's graph (xml_deadlock_report) in its file target. This reads them inside the service container, with
# the sqlcmd the image ships, writes them all to a file and prints a summary of each.
#
# Usage: mssql-deadlocks.sh <container id> <output file>
set -eu

container="$1"
out="$2"
here="$(dirname "$0")"

sqlcmd=""
for candidate in /opt/mssql-tools18/bin/sqlcmd /opt/mssql-tools/bin/sqlcmd; do
  if docker exec "$container" test -x "$candidate"; then
    sqlcmd="$candidate"
    break
  fi
done
if [ -z "$sqlcmd" ]; then
  echo "No sqlcmd in the SQL Server container; deadlocks not read."
  exit 0
fi

# mssql-tools18 checks the server's certificate unless told not to (-C); the older tools don't know the option.
trust=""
case "$sqlcmd" in *tools18*) trust="-C" ;; esac

mkdir -p "$(dirname "$out")"
docker cp "$here/mssql-deadlocks.sql" "$container:/tmp/mssql-deadlocks.sql"
# -y 0: no limit on the width of nvarchar(max) up to 1 MB, which one graph never reaches. It rules out -h -1, so the
# output starts with a column header, which the summary skips: it reads only what follows each marker.
# A diagnostic must not fail the job, so a failed read is reported and the script ends there.
if ! docker exec "$container" sh -c "\"$sqlcmd\" $trust -S localhost -U sa -P \"\$MSSQL_SA_PASSWORD\" -b -y 0 -i /tmp/mssql-deadlocks.sql" > "$out"; then
  echo "Could not read the deadlocks:"
  cat "$out"
  exit 0
fi

python3 -I "$here/mssql-deadlocks.py" "$out" || echo "Could not summarise the deadlocks; they are in $out."
