#!/usr/bin/env bash
# SPDX-License-Identifier: MulanPSL-2.0
# Standalone Release + ASan/UBSan test runner for PX-11 inner join engine.
# Uses the V3 compiler and generated headers from OGMW_OUT without modifying OGMW_OUT.
set -euo pipefail
og=$(cd "$(dirname "$0")/../.." && pwd -P)
ws=${WS:-$(realpath "$og/../..")}
out=$(realpath "${OGMW_OUT:?Set OGMW_OUT to the V3 build directory}")
gcc=$(realpath "${BINARYLIBS:-$ws/../binarylibs}/buildtools/gcc10.3")
export PATH="$gcc/gcc/bin:$PATH"
export LD_LIBRARY_PATH="$gcc/gcc/lib64:$gcc/gmp/lib:$gcc/mpc/lib:$gcc/mpfr/lib:$gcc/isl/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
ulimit -c 0
python3 -B - "$og" "$out" <<'PY'
from pathlib import Path
from subprocess import run
from tempfile import TemporaryDirectory
import shlex
import sys

og, out = map(Path, sys.argv[1:])
args = shlex.split((out / 'logs/src-gausskernel-runtime-executor-dstore_px_plan.cmd').read_text())
cwd = out / 'src/src/gausskernel/runtime/executor'
flags = [x for x in args[:args.index('-MMD')] if x != '-c']
# Search working-tree headers first so newly added PX-10/PX-11 headers resolve cleanly
# without mutating OGMW_OUT, while generated headers still come from OGMW_OUT.
flags = [flags[0], '-I' + str(og / 'src/include')] + flags[1:]
dstore = next(Path(x[2:]).parent for x in flags if x.startswith('-I') and
              (Path(x[2:]) / 'px/dstore_px.h').is_file())
flags += ['-ffunction-sections', '-fdata-sections', '-Wno-unused-parameter',
          '-Wno-unused-variable', '-Wno-deprecated-copy', '-Wno-implicit-fallthrough']
sources = (
    'common/backend/nodes/list',
    'gausskernel/storage/access/hash/hashfunc',
    'common/backend/utils/adt/int',
    'gausskernel/runtime/executor/nodeHash',
    'gausskernel/runtime/executor/dstore_px_plan',
    'gausskernel/runtime/executor/dstore_px_cache',
    'gausskernel/runtime/executor/dstore_px_exchange',
    'gausskernel/runtime/executor/dstore_px_join',
)
for sanitizer in (False, True):
    opts = flags.copy()
    if sanitizer:
        opts += ['-fsanitize=undefined,address', '-fno-sanitize=vptr', '-fno-sanitize-recover=all',
                 '-fno-pie', '-no-pie', '-O1', '-g']
    print('=== ' + ('ASan/UBSan' if sanitizer else 'Release') + ' ===', flush=True)
    with TemporaryDirectory(prefix='px-join-') as temp:
        objects = []
        for source in sources:
            obj = Path(temp) / (Path(source).name + '.o')
            run(opts + ['-c', '-o', obj, og / 'src' / (source + '.cpp')], cwd=cwd, check=True)
            objects.append(obj)
        exe = Path(temp) / 'join_test'
        test = og / 'src/test/dstore_px_join_test.cpp'
        run(opts + ['-Werror', '-idirafter', str(dstore / 'include'), '-Wl,--gc-sections',
                    '-o', exe, *objects, test], cwd=cwd, check=True)
        run([exe], check=True)
PY
