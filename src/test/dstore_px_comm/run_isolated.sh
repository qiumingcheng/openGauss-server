#!/usr/bin/env bash
# SPDX-License-Identifier: MulanPSL-2.0
# A fresh network, IPC and PID namespace per run. Fail closed if bwrap
# cannot create them. Never bind the donor's data, sockets or writable home.
set -euo pipefail
umask 077
ulimit -c 0
if (( $# < 4 )); then
    echo "Usage: bash run_isolated.sh BUILD GAUSSHOME BINARYLIBS FRESH_OUT [run options]" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd -P)
build=$(realpath -e "$1")
donor=$(realpath -e "$2")
libs=$(realpath -e "$3")
out=$(realpath -m "$4")
shift 4
server=$(realpath -e "${PX_BENCH_SERVER:-$build/gaussdb}")
links=${PX_BENCH_LINKS:-1}
[[ $UID != 0 && $UID == "$EUID" && $links =~ ^(1|2|4)$ && -x $server ]]
mkdir -m 700 -- "$out"
gcc="$libs/buildtools/gcc10.3"
deps="$gcc/gcc/lib64:$gcc/gmp/lib:$gcc/mpc/lib:$gcc/mpfr/lib:$gcc/isl/lib:$libs/native-lake/install/host-openblas/usr/lib64"
mounts=()
for dir in bin lib share etc; do
    [[ -d "$donor/$dir" && ! -L "$donor/$dir" ]]
    mounts+=(--ro-bind "$donor/$dir" "/donor/$dir")
done
readlink /proc/self/ns/net >"$out/host-net"
env -i PATH=/usr/bin:/bin bwrap --unshare-all --die-with-parent --new-session --cap-drop ALL --clearenv \
    --ro-bind /usr /usr --symlink usr/bin /bin --symlink usr/lib64 /lib64 --symlink usr/lib /lib \
    --ro-bind /etc /etc --dev /dev --proc /proc --tmpfs /tmp \
    --ro-bind "$build" "$build" --ro-bind "$libs" "$libs" --ro-bind "$server" /server \
    --ro-bind "$here" /src/test/dstore_px_comm \
    --ro-bind "$here/../../include/executor/dstore_px_flow.h" /src/include/executor/dstore_px_flow.h \
    "${mounts[@]}" --bind "$out" /out --chdir /out \
    --setenv PATH "$gcc/gcc/bin:/usr/bin:/bin" --setenv LD_LIBRARY_PATH "$deps" \
    --setenv HOME /tmp --setenv LC_ALL C --setenv PX_BENCH_SERVER /server --setenv PX_BENCH_LINKS "$links" \
    -- /bin/bash -ec '
        readlink /proc/self/ns/net > probe-net
        ! cmp -s host-net probe-net || exit 1
        awk -F: "NR > 2 {gsub(/ /, \"\", \$1); if (\$1 != \"lo\") exit 1}" /proc/net/dev
        exec bash /src/test/dstore_px_comm/run.sh "$1" /donor /out/run 27550 "${@:2}"
    ' px-bench "$build" "$@"
