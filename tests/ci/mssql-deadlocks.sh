#!/bin/sh
# Records the deadlocks SQL Server has during a CI job and reports them (#229), with the sqlcmd the service container's
# image ships.
#
#   mssql-deadlocks.sh start <container id>
#     Before the tests: starts the kopi_deadlocks event session (mssql-deadlocks-start.sql), waiting up to a minute for
#     the server to accept connections.
#   mssql-deadlocks.sh report <container id> <output file>
#     After the tests: stops the session, writes every graph it recorded to the file, and prints a summary of each.
#
# A diagnostic must not fail the job: when something goes wrong, this says so and exits 0.
set -eu

mode="$1"
container="$2"
here="$(dirname "$0")"

sqlcmd=""
for candidate in /opt/mssql-tools18/bin/sqlcmd /opt/mssql-tools/bin/sqlcmd; do
  if docker exec "$container" test -x "$candidate"; then
    sqlcmd="$candidate"
    break
  fi
done
if [ -z "$sqlcmd" ]; then
  echo "No sqlcmd in the SQL Server container; deadlocks not recorded."
  exit 0
fi

# mssql-tools18 checks the server's certificate unless told not to (-C); the older tools don't know the option.
trust=""
case "$sqlcmd" in *tools18*) trust="-C" ;; esac

# Runs a script from this folder in the container. -y 0: no limit on the width of nvarchar(max) up to 1 MB, which one
# graph never reaches. It rules out -h -1, so the output starts with a column header, which the summary skips.
run() {
  docker cp "$here/$1" "$container:/tmp/$1"
  docker exec "$container" sh -c "\"$sqlcmd\" $trust -S localhost -U sa -P \"\$MSSQL_SA_PASSWORD\" -b -y 0 -i /tmp/$1"
}

case "$mode" in
  start)
    for _ in $(seq 1 30); do
      if run mssql-deadlocks-start.sql > /dev/null 2>&1; then
        echo "Recording SQL Server deadlocks."
        exit 0
      fi
      sleep 2
    done
    echo "Could not start recording deadlocks:"
    run mssql-deadlocks-start.sql || true
    ;;
  report)
    out="$3"
    mkdir -p "$(dirname "$out")"
    if ! run mssql-deadlocks.sql > "$out"; then
      echo "Could not read the deadlocks:"
      cat "$out"
      exit 0
    fi
    python3 -I "$here/mssql-deadlocks.py" "$out" || echo "Could not summarise the deadlocks; they are in $out."
    ;;
  *)
    echo "Unknown mode: $mode"
    ;;
esac
