#!/usr/bin/env bash
# Build an isolated V3 SQL binary. No checkout, install, database or container.
# The default build includes all V3 and PX units. Optional extra sources are relative to openGauss.
#   bash integration/dstore/build_multiwrite.sh src/gausskernel/runtime/executor/execMain.cpp
# Additional units are remembered in the output directory for incremental builds.
# Requires patch for the pinned V3 row adapter. Pooled SQL sessions remain
# disabled unless the test postmaster starts with OG_DSTORE_V3_POOLED_SESSIONS=1.
set -euo pipefail
umask 077
OG=$(cd "$(dirname "$0")/../.." && pwd -P)
WS=${WS:-$(realpath "$OG/../..")}
seed=$(realpath "${OGMW_SEED:-$WS/dstore-perf-src/openGauss-server}")
export DS=$(realpath "${DS:-$WS/.worktrees/opengauss-dstore/dstore}")
out=$(realpath -m "${OGMW_OUT:-$WS/.build/px-20261229-first/ogmw}")
lib=$(realpath "${BINARYLIBS:-$WS/../binarylibs}")
rev=b5e15b81d7dc93ef4c1e893e2f8a90d30c31929e
base=5449d7c2479e8f86d6259c5a6ed2d25a21f51571
tools=$OG/integration/dstore
test -f "$seed/src/gausskernel/gaussdb" && test -d "$DS/interface" || exit 2
case "$out/" in "$seed/"*|"$OG/"*|"$DS/"*) echo "Use a separate build directory" >&2; exit 2;; esac
mkdir -p "$out"
exec 9>"$out/.build.lock"
flock -w 300 9
if [[ ! -e "$out/.seed" ]]; then
    [[ ! -e "$out/src" && ! -e "$out/multiwrite" && ! -e "$out/gaussdb" ]] ||
        { echo "Use a fresh OGMW_OUT" >&2; exit 2; }
    tree=$(git -C "$OG" rev-parse "$base:src")
    [[ $(git -C "$seed" rev-parse HEAD:src) == "$tree" ]] &&
        git -C "$seed" diff --quiet HEAD -- src integration/dstore ||
        { echo "Incompatible Release objects" >&2; exit 2; }
    stage=$(mktemp -d "$out/stage.XXXXXXXX")
    mkdir "$stage/src" "$stage/multiwrite"
    # Never hard-link objects to the donor. Keep every generated file private.
    tar -C "$seed" --exclude=src/gausskernel/gaussdb -cf - src contrib integration configure config.status |
        tar -C "$stage/src" -xf -
    git -C "$OG" archive "$rev" integration/dstore \
        src/gausskernel/storage/access/heap/dstore_{row,index}.inc src/gausskernel/storage/smgr/dstore.inc |
        tar -C "$stage/multiwrite" -xf -
    python3 -B - "$seed" "$stage/src" "$out/src" <<'PY'
from pathlib import Path
import os,sys
seed,stage,root=map(Path,sys.argv[1:])
for link in stage.rglob('*'):
    if link.is_symlink() and os.readlink(link).startswith(str(seed)+'/'):
        dest = Path(os.readlink(link)).relative_to(seed)
        link.unlink()
        link.symlink_to(root/dest)
makefile = stage/'src/Makefile.global'
makefile.write_text(makefile.read_text().replace(str(seed),str(root)))
PY
    mv "$stage/src" "$stage/multiwrite" "$out/"
    rmdir "$stage"
    printf '%s\n' "$seed" "$rev" "$base" > "$out/.seed"
fi
printf '%s\n' "$seed" "$rev" "$base" | cmp - "$out/.seed"
export PATH="$lib/buildtools/gcc10.3/gcc/bin:$PATH"
gcc=$lib/buildtools/gcc10.3
export LD_LIBRARY_PATH="$gcc/gcc/lib64:$gcc/gmp/lib:$gcc/mpc/lib:$gcc/mpfr/lib:$gcc/isl/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
native=$lib/native-lake/install
export LD_LIBRARY_PATH="$native/host-openblas/usr/lib64:$LD_LIBRARY_PATH"
export LIBRARY_PATH="$native/host-openblas/usr/lib64${LIBRARY_PATH:+:$LIBRARY_PATH}"
export OG_LAKE_ROARING_ARCHIVE="${OG_LAKE_ROARING_ARCHIVE:-$native/roaring-oom-component/local_20261123_203300_v2_roaring_oom/lib64/libroaring.a}"
export OG_LAKE_PQ_BLAS_ARCHIVE="${OG_LAKE_PQ_BLAS_ARCHIVE:-$native/pq-openblas/local_20261123_203300_v2_blas/lib/libog_lake_pq_openblas.a}"
export OG_LAKE_PQ_ARCHIVE="$out/src/contrib/og_lake/pq/libog_lake_pq_cpu.a"
export OGMW_OUT="$out"
python3 -B "$tools/multiwrite_build.py" "$@"
