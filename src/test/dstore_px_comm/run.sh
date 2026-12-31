#!/usr/bin/env bash
# SPDX-License-Identifier: MulanPSL-2.0
# Start two disposable loopback instances. Never connect to an existing database.
set -euo pipefail
umask 077
if (( $# < 4 )); then
    echo "Usage: bash run.sh BUILD GAUSSHOME FRESH_RESULT_DIR BASE_PORT [run options]" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd -P)
build=$(realpath "$1")
donor=$(realpath "$2")
out=$(realpath -m "$3")
port=$4
shift 4
links=${PX_BENCH_LINKS:-1}
[[ $links =~ ^(1|2|4)$ ]] || { echo 'PX_BENCH_LINKS must be 1, 2, or 4' >&2; exit 2; }
export PX_BENCH_LINKS="$links"
[[ $port =~ ^[1-9][0-9]{3,4}$ && $port -ge 1024 && $port -le 65520 ]]
[[ $out =~ ^/[a-zA-Z0-9_./-]+$ && ${#out} -lt 82 && $(id -u) != 0 ]] ||
    { echo 'Use a non-root account and a short, simple directory for Unix sockets.' >&2; exit 2; }
mkdir -m 700 -- "$out"
server=${PX_BENCH_SERVER:-$build/gaussdb}
nm -D "$server" | grep ' T .*PxCommSendData' >/dev/null ||
    { echo "Need a matching multiwrite server with PxCommSendData" >&2; exit 2; }
python3 -B "$here/build_probe.py" "$build" "$out/px_comm_probe.so"
export GAUSSHOME="$out/home" GAUSSLOG="$out/log" MPPDB_ENV_SEPARATE_PATH="$out/env"
unset PGHOSTADDR PGOPTIONS PGSERVICE PGPASSFILE PGSERVICEFILE
export PGHOST="$out/sock" PGDATABASE=postgres
PGUSER=$(id -un)
export PGUSER
mkdir "$GAUSSHOME" "$GAUSSLOG" "$MPPDB_ENV_SEPARATE_PATH" "$PGHOST"
for tree in bin lib share etc; do
    [[ -d "$donor/$tree" && ! -L "$donor/$tree" ]]
    cp --reflink=auto -a -- "$donor/$tree" "$GAUSSHOME/"
done
[[ ! -L "$GAUSSHOME/lib/postgresql" ]]
install -m 700 "$server" "$out/server"
mv -T "$out/server" "$GAUSSHOME/bin/gaussdb"
mv -T "$out/px_comm_probe.so" "$GAUSSHOME/lib/postgresql/px_comm_probe.so"
export PATH="$GAUSSHOME/bin:$PATH"
export LD_LIBRARY_PATH="$GAUSSHOME/lib:$GAUSSHOME/lib/postgresql${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export OPENBLAS_NUM_THREADS=1 LC_ALL=C
unset PGDATA PGPORT PGPASSWORD
for setting in "${!OG_DSTORE_@}" "${!DSTORE_@}"; do
    unset "$setting"
done
export OG_DSTORE_PX_LOCAL=127.0.0.1 OG_DSTORE_PX_PEER=127.0.0.1 OG_DSTORE_PX_PLAN_CACHE=0
export OG_DSTORE_PX_BENCH=1 OG_DSTORE_PX_MEMBERSHIP="$out/membership"
printf '1 ACTIVE ACTIVE\n' >"$OG_DSTORE_PX_MEMBERSHIP"
secret=$(mktemp "$out/pw.XXXXXXXX")
cleanup() {
    local rc=$? side d pid
    trap - EXIT
    rm -f -- "$secret"
    for side in 1 0; do
        d="$out/data$side"
        [[ -e "$d/postmaster.pid" ]] || continue
        pid=$(head -1 "$d/postmaster.pid")
        if [[ $(readlink "/proc/$pid/exe") == "$GAUSSHOME/bin/gaussdb" && $(sed -n '2p' "$d/postmaster.pid") == "$d" ]]; then
            gs_ctl stop -D "$d" -m fast -w -t 45 >"$out/stop-$side.log" 2>&1 || rc=1
        else
            echo "Unexpected process identity for $d, skipped stop" >&2
            rc=1
        fi
    done
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
python3 -B -c 'import secrets; print("Pa7!"+secrets.token_hex(12))' >"$secret"
for side in 0 1; do
    d="$out/data$side"
    p=$((port+10*side))
    gs_initdb -D "$d" --nodename="pxbench$side" --locale=C --encoding=UTF8 --pwfile="$secret" >"$out/init-$side.log" 2>&1
    cat >>"$d/postgresql.conf" <<CONFIG
port=$p
listen_addresses=' '
unix_socket_directory='$PGHOST'
unix_socket_permissions=0700
comm_control_port=$((p+3))
comm_sctp_port=$((p+4))
comm_link_num=$links
comm_max_stream=128
comm_max_receiver=2
shared_buffers='128MB'
max_process_memory='3GB'
max_connections=48
enable_thread_pool=off
job_queue_processes=0
autovacuum=off
logging_collector=off
CONFIG
    export OG_DSTORE_PX_SLOT=$side OG_DSTORE_PX_PEER_CTRL=$((port+13-10*side)) OG_DSTORE_PX_PEER_DATA=$((port+14-10*side))
    gs_ctl start -D "$d" -Z single_node -l "$out/db-$side.log" -w -t 45 >"$out/start-$side.log" 2>&1
    gsql -p "$p" -h "$PGHOST" -d postgres -X -v ON_ERROR_STOP=1 >"$out/register-$side.log" <<'SQL'
BEGIN;
CREATE FUNCTION public.px_bench_status() RETURNS text AS '$libdir/px_comm_probe','px_bench_status' LANGUAGE C;
CREATE FUNCTION public.px_bench_exchange(boolean,bigint,integer,integer,integer) RETURNS text
  AS '$libdir/px_comm_probe','px_bench_exchange' LANGUAGE C STRICT;
REVOKE ALL ON FUNCTION public.px_bench_status() FROM PUBLIC;
REVOKE ALL ON FUNCTION public.px_bench_exchange(boolean,bigint,integer,integer,integer) FROM PUBLIC;
COMMIT;
SELECT public.px_bench_status();
SQL
done
rm -f -- "$secret"
sha256sum "$GAUSSHOME/bin/gaussdb" "$GAUSSHOME/lib/postgresql/px_comm_probe.so" >"$out/sha256.txt"
python3 -B "$here/run.py" "$port" "$out" "$@"
