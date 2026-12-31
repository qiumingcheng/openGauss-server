# SPDX-License-Identifier: MulanPSL-2.0
"""Compile only the test UDF, reusing the configured multiwrite compiler flags."""
from pathlib import Path
import shlex
import subprocess
import sys

if __name__ == '__main__':
    build, output = (Path(x).resolve() for x in sys.argv[1:])
    command = build / 'logs/src-gausskernel-cbb-communication-dstore_px_comm.cmd'
    args = shlex.split(command.read_text())
    if output.exists() or Path(args[0]).name != 'g++' or '-DOG_DSTORE_MULTIWRITE_V3=1' not in args:
        raise SystemExit('Expected a multiwrite build and a fresh output file')
    flags = [x for x in args[:args.index('-MMD')] if x != '-c']
    probe = Path(__file__).resolve().with_name('probe.cpp')
    subprocess.run(flags + ['-fPIC', '-shared', '-o', str(output), str(probe)],
                   cwd=build / 'src/src/gausskernel/cbb/communication', check=True)
