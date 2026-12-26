#!/usr/bin/env python3
"""Compile the current DiskANN query beam without starting openGauss.

Copy this file and diskann_beam_test.cpp together. The product source is
located from the scripts' ancestors, or supplied with --source PATH.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
SRC = Path("src/gausskernel/storage/access/datavec/diskannscan.cpp")


def find_source():
    for directory in HERE.parents:
        for root in (directory, directory / "openGauss-vector-filter-p12"):
            if (root / SRC).is_file():
                return root / SRC
    raise SystemExit("Unable to locate diskannscan.cpp, specify --source PATH")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, help="Path to the target diskannscan.cpp")
    parser.add_argument("--sanitize", action="store_true", help="Enable AddressSanitizer and UBSan")
    parser.add_argument("--seed", type=int, default=20261225)
    args = parser.parse_args()
    if not 0 <= args.seed <= 0xffffffff:
        parser.error("seed must be an unsigned 32-bit integer")
    source = args.source or find_source()
    data = source.read_bytes()
    start = b"struct DiskAnnBeamNode {"
    end = b"struct DiskAnnQueryScanState {"
    if data.count(start) != 1 or data.count(end) != 1 or data.index(end) <= data.index(start):
        raise SystemExit("DiskANN beam boundaries changed, check the product source")
    block = data[data.index(start):data.index(end)]
    compiler = shlex.split(os.environ.get("CXX", "c++"))
    flags = ["-std=c++14", "-Wall", "-Wextra", "-Werror"]
    if args.sanitize:
        flags += ["-O1", "-g", "-fno-omit-frame-pointer", "-fsanitize=address,undefined",
                  "-fno-sanitize-recover=all", "-fno-pie", "-no-pie"]
    else:
        flags += ["-O2"]
    with tempfile.TemporaryDirectory(prefix="diskann-beam-") as temp:
        directory = Path(temp)
        (directory / "actual_diskann_beam.inc").write_bytes(block)
        executable = directory / "beam-test"
        subprocess.run(compiler + flags + ["-I", temp, str(HERE / "diskann_beam_test.cpp"),
                                          "-o", str(executable)], check=True)
        result = json.loads(subprocess.check_output([str(executable), str(args.seed)], text=True))
    result.update(compiler=subprocess.check_output(compiler + ["--version"], text=True).splitlines()[0],
                  flags=flags, seed=args.seed, beam_sha256=hashlib.sha256(block).hexdigest(),
                  source_sha256=hashlib.sha256(data).hexdigest())
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
