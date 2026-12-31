#!/usr/bin/env bash
# SPDX-License-Identifier: MulanPSL-2.0
# Run the offline suites against the compiler and headers from a private
# multi-writer build. Set OGMW_OUT to a previous build_multiwrite.sh output.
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
import sys, shlex

og, out = map(Path, sys.argv[1:])
args = shlex.split((out / 'logs/src-gausskernel-runtime-executor-dstore_px_plan.cmd').read_text())
cwd = out / 'src/src/gausskernel/runtime/executor'
flags = [x for x in args[:args.index('-MMD')] if x != '-c']
flags += ['-ffunction-sections', '-fdata-sections', '-Werror', '-Wno-unused-parameter',
          '-Wno-unused-variable', '-Wno-deprecated-copy', '-Wno-implicit-fallthrough']
for name in ('plan', 'cache', 'local'):
    header = Path('src/include/executor') / ('dstore_px_' + name + '.h')
    if (og / header).read_bytes() != (out / 'src' / header).read_bytes():
        raise SystemExit('Please rebuild the matching V3 headers before testing.')
for sanitizer in (False, True):
    opts = flags.copy()
    if sanitizer:
        opts += ['-fsanitize=undefined,address', '-fno-sanitize=vptr', '-fno-sanitize-recover=all', '-O1', '-g']
    print('ASan/UBSan' if sanitizer else 'Release', flush=True)
    with TemporaryDirectory(prefix='px-offline-', dir=out) as temp:
        objs = []
        for name in ('common/backend/nodes/list', 'gausskernel/runtime/executor/dstore_px_plan',
                     'gausskernel/runtime/executor/dstore_px_cache', 'gausskernel/runtime/executor/dstore_px_local'):
            obj = Path(temp) / (Path(name).name + '.o')
            run(opts + ['-c', '-o', obj, og / 'src' / (name + '.cpp')], cwd=cwd, check=True)
            objs.append(obj)
        for suite in ('plan', 'cache', 'local', 'merge_bounds'):
            exe = Path(temp) / suite
            test = og / 'src/test' / ('dstore_px_' + suite + '_test.cpp')
            run(opts + ['-Wl,--gc-sections', '-o', exe, *objs, test], cwd=cwd, check=True)
            run([exe], check=True)
PY
