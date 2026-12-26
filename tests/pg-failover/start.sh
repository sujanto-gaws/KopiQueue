#!/bin/sh
# Starts a PostgreSQL primary and a streaming standby of it in Docker, for the test that promotes the standby
# (NpgsqlFailoverTests; design §5.5, FR-MNT-01, NFR-REL-05):
#   127.0.0.1:5442  primary   (KOPI_TEST_PG_FAILOVER_PRIMARY)
#   127.0.0.1:5443  standby   (KOPI_TEST_PG_FAILOVER_STANDBY)
# Usage: tests/pg-failover/start.sh <postgres major version> <postgres password>
# The test promotes the standby, which cannot be undone: run this again before each run of the test. It removes the pair
# it started before.
set -eu
version=$1
password=$2
primary=kopi-failover-primary
standby=kopi-failover-standby
network=kopi-failover
export MSYS_NO_PATHCONV=1 # Git Bash on Windows would rewrite the paths passed to docker

docker rm -f "$primary" "$standby" > /dev/null 2>&1 || true
docker network create "$network" > /dev/null 2>&1 || true

docker run -d --name "$primary" --network "$network" -e POSTGRES_PASSWORD="$password" -p 127.0.0.1:5442:5432 \
  "postgres:$version" -c wal_level=replica -c max_wal_senders=4 > /dev/null

# The image first runs a temporary server on its socket only, to initialise: wait for the real one, on TCP.
wait_for() {
  name=$1
  for _ in $(seq 1 60); do
    if docker exec "$name" pg_isready -q -h 127.0.0.1 -U postgres > /dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "$name did not come up:" >&2
  docker logs "$name" >&2 || true
  exit 1
}
wait_for "$primary"

# The image's pg_hba.conf lets every host in with a password, but "all" databases does not include replication.
docker exec -u postgres "$primary" sh -c \
  'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf" && pg_ctl reload -s -D "$PGDATA"'

# The standby copies the primary, then follows it (pg_basebackup -R writes standby.signal and primary_conninfo).
docker run -d --name "$standby" --network "$network" --user postgres -e PGPASSWORD="$password" -e PGDATA=/tmp/standby \
  -p 127.0.0.1:5443:5432 --entrypoint sh "postgres:$version" -c \
  'pg_basebackup -h kopi-failover-primary -U postgres -D "$PGDATA" -R -X stream && chmod 700 "$PGDATA" && exec postgres -c hot_standby=on -c listen_addresses="*"' \
  > /dev/null
wait_for "$standby"

recovering=$(docker exec -e PGPASSWORD="$password" "$standby" psql -X -h 127.0.0.1 -U postgres -Atc 'SELECT pg_is_in_recovery()')
if [ "$recovering" != t ]; then
  echo "$standby is not a standby (pg_is_in_recovery() = $recovering)" >&2
  exit 1
fi
echo "PostgreSQL $version: the primary is up on 5442 and its standby on 5443"
