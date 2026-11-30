#!/usr/bin/env bash
# End-to-end sync tests: the real engine (engine/) syncing from a fake Tally into a throwaway
# MongoDB and/or MySQL server. Nothing outside a temporary folder is touched.
#
#   tests/e2e/run.sh            # both backends
#   tests/e2e/run.sh mongo      # one backend
#
# Needs python3 and the .NET 8 SDK (DOTNET=/path/to/dotnet if it is not on PATH), plus:
#   mongo: MONGOD (default: mongod) and MONGOSH (default: mongosh)
#   mysql: MYSQL_HOME = an extracted MySQL 8.x server folder (contains bin/mysqld and bin/mysql),
#          e.g. the macOS/Linux "TAR Archive" from https://dev.mysql.com/downloads/mysql/
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
DOTNET="${DOTNET:-dotnet}"
WORK="${E2E_WORK:-$(mktemp -d)}"
BACKENDS=("$@"); [ ${#BACKENDS[@]} -eq 0 ] && BACKENDS=(mongo mysql)

TALLY_PORT=19131; API_PORT=18131; ENGINE_PORT=47931; MONGO_PORT=27931; MYSQL_PORT=33131
export MYSQL_ROOT_PASSWORD="p;w='\"x"   # separators on purpose: connection strings must survive them
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  [ -n "${MYSQL_HOME:-}" ] && MYSQL_PWD="$MYSQL_ROOT_PASSWORD" "$MYSQL_HOME/bin/mysqladmin" -uroot -h127.0.0.1 -P$MYSQL_PORT shutdown 2>/dev/null || true
}
trap cleanup EXIT

wait_for() { for _ in $(seq 1 60); do grep -q "$2" "$1" 2>/dev/null && return 0; sleep 1; done; echo "timed out waiting for $2 in $1"; cat "$1"; exit 1; }

echo "work folder: $WORK"
mkdir -p "$WORK/logs"
"$DOTNET" build "$ROOT/engine/Acczite.Engine.csproj" -nologo -v:q
ENGINE_DLL="$ROOT/engine/bin/Debug/net8.0/Acczite.Engine.dll"
DOTNET_DIR="$(dirname "$(command -v "$DOTNET")")"

python3 -I "$HERE/fake_tally.py" $TALLY_PORT > "$WORK/logs/tally.log" 2>&1 & PIDS+=($!)
python3 -I "$HERE/fake_api.py" $API_PORT > "$WORK/logs/api.log" 2>&1 & PIDS+=($!)
wait_for "$WORK/logs/tally.log" FAKE_TALLY_READY
wait_for "$WORK/logs/api.log" FAKE_API_READY

start_engine() {
  rm -rf "$WORK/engine-data"; mkdir -p "$WORK/engine-data"
  : > "$WORK/logs/engine.out"
  ACCZITE_ENGINE_TOKEN=tok ACCZITE_ENGINE_PORT=$ENGINE_PORT ACCZITE_DATA_DIR="$WORK/engine-data" \
    ApiBaseUrl="http://127.0.0.1:$API_PORT" DOTNET_ROOT="$DOTNET_DIR" \
    "$DOTNET" "$ENGINE_DLL" > "$WORK/logs/engine.out" 2> "$WORK/logs/engine.err" &
  ENGINE_PID=$!; PIDS+=($ENGINE_PID)
  wait_for "$WORK/logs/engine.out" ACCZITE_ENGINE_READY
}

status=0
for backend in "${BACKENDS[@]}"; do
  case "$backend" in
    mongo)
      mkdir -p "$WORK/mongo"
      "${MONGOD:-mongod}" --port $MONGO_PORT --bind_ip 127.0.0.1 --dbpath "$WORK/mongo" --logpath "$WORK/logs/mongod.log" > /dev/null 2>&1 & PIDS+=($!)
      sleep 3 ;;
    mysql)
      : "${MYSQL_HOME:?set MYSQL_HOME to an extracted MySQL 8.x folder}"
      mkdir -p "$WORK/mysql"
      "$MYSQL_HOME/bin/mysqld" --no-defaults --initialize-insecure --basedir="$MYSQL_HOME" --datadir="$WORK/mysql" --log-error="$WORK/logs/mysql-init.log"
      # Relative socket name: mysqld creates it in its data folder (absolute paths over 103 characters fail).
      "$MYSQL_HOME/bin/mysqld" --no-defaults --basedir="$MYSQL_HOME" --datadir="$WORK/mysql" --port=$MYSQL_PORT \
        --bind-address=127.0.0.1 --socket=m.sock --mysqlx=OFF --log-error="$WORK/logs/mysqld.log" & PIDS+=($!)
      for _ in $(seq 1 40); do "$MYSQL_HOME/bin/mysqladmin" -uroot -h127.0.0.1 -P$MYSQL_PORT ping 2>/dev/null | grep -q alive && break; sleep 1; done
      "$MYSQL_HOME/bin/mysql" -uroot -h127.0.0.1 -P$MYSQL_PORT -e "ALTER USER 'root'@'localhost' IDENTIFIED BY 'p;w=''\"x';"
      export MYSQL_CLIENT="$MYSQL_HOME/bin/mysql" ;;
    *) echo "unknown backend $backend"; exit 2 ;;
  esac

  start_engine
  TALLY_PORT=$TALLY_PORT ENGINE_PORT=$ENGINE_PORT MONGO_PORT=$MONGO_PORT MYSQL_PORT=$MYSQL_PORT \
    python3 -I -u "$HERE/e2e.py" "$backend" | tee "$WORK/logs/e2e-$backend.log" || status=1
  kill $ENGINE_PID 2>/dev/null || true
done

echo "logs: $WORK/logs"
exit $status
