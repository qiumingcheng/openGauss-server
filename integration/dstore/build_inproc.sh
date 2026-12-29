#!/bin/bash
# Portable build script for the in-process DStore shared library (libog_dstore_inproc.so).
# Required environment variables (or pass matching DSTORE_PREFIX / UTILS_PREFIX / LOCAL_LIB_PATH):
#   DSTORE_SRC_INCLUDE  - directory containing DStore "interface/" and "include/" headers
#   DSTORE_LIB_DIR      - directory containing libogdstore.a (e.g. $INSTALL/dstore/lib)
#   UTILS_PREFIX        - directory containing utils "include/" and "lib/" (libgsutils.so)
#   LOCAL_LIB_PATH      - directory containing "secure/{include,lib}" and "cjson/lib"
#   OUT_SO              - output path (default: $DSTORE_LIB_DIR/libog_dstore_inproc.so)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
DSTORE_SRC_INCLUDE="${DSTORE_SRC_INCLUDE:?set DSTORE_SRC_INCLUDE (parent of interface/ and include/)}"
DSTORE_LIB_DIR="${DSTORE_LIB_DIR:?set DSTORE_LIB_DIR (directory containing libogdstore.a)}"
UTILS_PREFIX="${UTILS_PREFIX:?set UTILS_PREFIX (parent of include/ and lib/libgsutils.so)}"
LOCAL_LIB_PATH="${LOCAL_LIB_PATH:?set LOCAL_LIB_PATH (parent of secure/ and cjson/)}"
OUT_SO="${OUT_SO:-$DSTORE_LIB_DIR/libog_dstore_inproc.so}"
CXX="${CXX:-g++}"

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
  -Wl,--wrap=_ZN6DSTORE11BgWalWriterC1EPNS_23DstoreMemoryContextDataEPNS_9WalStreamEj \
  -Wl,--wrap=_ZN6DSTORE11BgWalWriter3RunEv \
  -Wl,--wrap=_ZN6DSTORE11BgWalWriter4StopEv \
  -Wl,--wrap=_ZN6DSTORE11BgWalWriter16WakeUpIfSleepingEv \
  -Wl,--wrap=_ZN6DSTORE10VFSAdapter8OpenFileEPKciPP14FileDescriptor \
  -Wl,--wrap=_ZN6DSTORE10VFSAdapter8OpenFileEtPKci \
  -Wl,--wrap=_ZN6DSTORE7WalFile10PwriteSyncEPKvml \
  -Wl,--wrap=_ZN6DSTORE7WalFile11PwriteAsyncEPKvmlP14AsyncIoContext \
  -Wl,--wrap=_ZN6DSTORE7WalFile5FsyncEv \
  -Wl,--wrap=_ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE3EEEvNS_3XidERmb \
  -Wl,--wrap=_ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistENS_15WalGroupLsnInfoE \
  -Wl,--wrap=_ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistEmm \
  -Wl,--wrap=_ZN6DSTORE10VFSAdapter13WritePageSyncENS_6PageIdEPKv \
  -Wl,--wrap=_ZN6DSTORE10VFSAdapter14WritePageAsyncENS_6PageIdEPKvP14AsyncIoContext \
  -Wl,--wrap=_ZN6DSTORE7WalFile7IsDioRwEv \
  -Wl,--wrap=_ZN6DSTORE5Btree17CompareKeyToTupleEPNS_7BtrPageEPNS_20BtrPageLinkAndStatusEtb \
  -Wl,--wrap=_ZN6DSTORE5Btree18BinarySearchOnPageEPNS_7BtrPageEb \
  -Wl,--wrap=_ZN6DSTORE15BufLruListArray16BufferAccessStatEPNS_10BufferDescE \
  -Wl,--wrap=_ZN6DSTORE16HeapPruneHandler12TryPrunePageEtbPb \
  -Wl,--wrap=_ZN6DSTORE18UndoZoneTrxManager14SetSlotUndoPtrENS_3XidENS_15ItemPointerDataEb \
  -Wl,--wrap=_ZN6DSTORE18UndoZoneTrxManager22GetSlotUndoRecordCountENS_3XidE \
  -Wl,--wrap=_ZN6DSTORE18UndoZoneTrxManager25RemoveSlotUndoRecordCountENS_3XidE \
  -Wl,--wrap=_ZN6DSTORE10BtreeSplit14FormIndexTupleEPmPbPNS_15ItemPointerDataEPPNS_10IndexTupleE \
  -Wl,--wrap=_ZN6DSTORE14TransactionMgr23ExtendUndoSpaceIfNeededENS_3XidEj \
  -Wl,--wrap=_ZN6DSTORE8UndoZone16InsertUndoRecordEPNS_10UndoRecordE \
  -Wl,--wrap=_ZN6DSTORE18UndoZoneTrxManager9AllocSlotEv \
  -Wl,--wrap=_ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE4EEEvNS_3XidERmb \
  -Wl,--wrap=_ZN6DSTORE12LockResource15ReleaseAllLocksEv \
  -Wl,--wrap=_ZN6DSTORE14TransactionMgr21CommitTransactionSlotENS_3XidEb \
  -Wl,--wrap=_ZN6DSTORE10VFSAdapter12ReadPageSyncENS_6PageIdEPv \
  -Wl,--wrap=_ZN6DSTORE10VFSAdapter12ReadPageSyncEP14FileDescriptorjPv \
  -Wl,-rpath,"$UTILS_PREFIX/lib:$LOCAL_LIB_PATH/secure/lib:$LOCAL_LIB_PATH/cjson/lib" \
  -logdstore -lgsutils -lcjson -llz4 -lz -lsecurec -ldl \
  -o "${OUT_SO}.next"
mv "${OUT_SO}.next" "$OUT_SO"
ls -lh "$OUT_SO"
