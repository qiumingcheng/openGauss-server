#!/bin/bash
# Portable build script for the in-process DStore shared library (libog_dstore_inproc.so).
# Links cleanly against native DStore (qiumingcheng/dstore branch codex/dstore-perf-opt)
# with ZERO --wrap linker hooks!
# Required environment variables:
#   DSTORE_SRC_INCLUDE  - directory containing DStore "interface/" and "include/" headers
#   DSTORE_LIB_DIR      - directory containing libdstore.a (or libogdstore.a)
#   UTILS_PREFIX        - directory containing utils "include/" and "lib/" (libgsutils.so)
#   LOCAL_LIB_PATH      - directory containing "secure/{include,lib}" and "cjson/lib"
#   OUT_SO              - output path (default: $DSTORE_LIB_DIR/libog_dstore_inproc.so)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
DSTORE_SRC_INCLUDE="${DSTORE_SRC_INCLUDE:?set DSTORE_SRC_INCLUDE (parent of interface/ and include/)}"
DSTORE_LIB_DIR="${DSTORE_LIB_DIR:?set DSTORE_LIB_DIR (directory containing libdstore.a or libogdstore.a)}"
UTILS_PREFIX="${UTILS_PREFIX:?set UTILS_PREFIX (parent of include/ and lib/libgsutils.so)}"
LOCAL_LIB_PATH="${LOCAL_LIB_PATH:?set LOCAL_LIB_PATH (parent of secure/ and cjson/)}"
OUT_SO="${OUT_SO:-$DSTORE_LIB_DIR/libog_dstore_inproc.so}"
CXX="${CXX:-g++}"

if [ -z "${DSTORE_LIB_NAME:-}" ]; then
  if [ -f "$DSTORE_LIB_DIR/libdstore.a" ]; then
    DSTORE_LIB_NAME="dstore"
  else
    DSTORE_LIB_NAME="ogdstore"
  fi
fi

mkdir -p "$(dirname "$OUT_SO")"
"$CXX" -std=gnu++14 -shared -fPIC -fvisibility=hidden -g -O3 -Wall \
  -msse4.2 -mcx16 -fno-strict-aliasing -pthread -DSUPPORT_TRANSACTION_CR \
  -I"$DSTORE_SRC_INCLUDE/interface" -I"$DSTORE_SRC_INCLUDE/include" \
  -I"$UTILS_PREFIX/include" -I"$LOCAL_LIB_PATH/secure/include" \
  "$SCRIPT_DIR/inproc_engine.cpp" \
  -L"$DSTORE_LIB_DIR" -L"$UTILS_PREFIX/lib" \
  -L"$LOCAL_LIB_PATH/secure/lib" -L"$LOCAL_LIB_PATH/cjson/lib" \
  -Wl,-Bsymbolic \
  -Wl,--exclude-libs,ALL \
  -Wl,-rpath,"$UTILS_PREFIX/lib:$LOCAL_LIB_PATH/secure/lib:$LOCAL_LIB_PATH/cjson/lib" \
  "-l${DSTORE_LIB_NAME}" -lgsutils -lcjson -llz4 -lz -lsecurec -ldl \
  -o "${OUT_SO}.next"
mv "${OUT_SO}.next" "$OUT_SO"
ls -lh "$OUT_SO"
