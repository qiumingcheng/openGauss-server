#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-2.0-or-later
# Tiered test runner (L0 / L1 / L2) for openGauss + DStore + Native Lake GV
# (and optional coordinated delegation to DStore multi-write tiers).
#
# Tiers:
#   L0 (~5-6 min)  : Fast core gate
#                    - ordinary.py (og_dstore) + rows.py (og_dstore_row)
#                    - og_dstore_row native lake 4 suites (layout, view, aligned, flashback)
#                    - 1-round official 17-workload bench_interleaved_final.py
#                    - [optional --dstore-repo] DStore L0 (173 Python + core C++ + 3-table V3)
#   L1 (~16-20 min): Standard full regression
#                    - All of L0
#                    - og_dstore (page mode) native lake 4 suites (8/8 lake suites total)
#                    - [optional --dstore-repo] DStore L1 (full C++/ASan + 173 Python + 5 live dual-container proofs)
#   L2 (~40-60 min): Deep stress & multi-round benchmark regression
#                    - All of L1
#                    - Multi-round bench_interleaved_final.py (default 5 rounds) + bench_ustore_vs_dstore.py
#                    - [optional --dstore-repo] DStore L2 (L1 + extended soak/EPQ/DSS/CMS live proofs)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
PYTHON_BIN="${PYTHON:-python3}"
TIER="L0"
OUT_DIR=""
DSTORE_REPO=""
DSTORE_EXTRA_ARGS=()
L2_BENCH_ROUNDS="${L2_BENCH_ROUNDS:-5}"
LIST_ONLY=0
DRY_RUN=0
SKIP_PERF=0
SKIP_LAKE=0
SKIP_BASIC=0

usage() {
    cat <<'EOF'
Usage: run_tiers.sh [--tier L0|L1|L2] [--out-dir DIR] [--python BIN]
                    [--dstore-repo DIR] [--l2-bench-rounds N]
                    [--skip-basic] [--skip-lake] [--skip-perf]
                    [--list] [--dry-run] [-- dstore-runner-args...]

Requires a running isolated openGauss instance with og_dstore (16237) and
og_dstore_row (16238) tablespaces, plus PGHOST, PGPORT, PGDATA exported
(unless --list or --dry-run is specified).
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --tier)
            TIER="${2:?missing tier}"; shift 2 ;;
        --out-dir)
            OUT_DIR="${2:?missing out-dir}"; shift 2 ;;
        --python)
            PYTHON_BIN="${2:?missing python}"; shift 2 ;;
        --dstore-repo)
            DSTORE_REPO="${2:?missing dstore-repo}"; shift 2 ;;
        --l2-bench-rounds)
            L2_BENCH_ROUNDS="${2:?missing rounds}"; shift 2 ;;
        --skip-basic)
            SKIP_BASIC=1; shift ;;
        --skip-lake)
            SKIP_LAKE=1; shift ;;
        --skip-perf)
            SKIP_PERF=1; shift ;;
        --list)
            LIST_ONLY=1; shift ;;
        --dry-run)
            DRY_RUN=1; shift ;;
        -h|--help)
            usage; exit 0 ;;
        --)
            shift
            DSTORE_EXTRA_ARGS=("$@")
            break ;;
        *)
            echo "Unknown argument: $1" >&2
            usage >&2
            exit 2 ;;
    esac
done

case "$TIER" in
    L0|L1|L2) ;;
    *)
        echo "Invalid --tier '$TIER' (expected L0, L1, or L2)" >&2
        exit 2 ;;
esac

if [[ -z "$OUT_DIR" ]]; then
    OUT_DIR="$(pwd -P)/dstore_tier_${TIER}_$(date +%Y%m%d_%H%M%S)"
fi

print_plan() {
    echo "=== Tier $TIER Plan (openGauss + DStore + Native Lake) ==="
    if [[ "$SKIP_BASIC" -eq 0 ]]; then
        echo "  [L0/basic] ordinary.py (og_dstore page mode)"
        echo "  [L0/basic] rows.py (og_dstore_row row mode)"
    fi
    if [[ "$SKIP_LAKE" -eq 0 ]]; then
        echo "  [L0/lake]  og_dstore_row: lake.py --mode layout, view, aligned + flashback.py"
        if [[ "$TIER" == "L1" || "$TIER" == "L2" ]]; then
            echo "  [L1/lake]  og_dstore:     lake.py --mode layout, view, aligned + flashback.py"
        fi
    fi
    if [[ "$SKIP_PERF" -eq 0 ]]; then
        echo "  [L0/perf]  bench_interleaved_final.py (1 round, 17 workloads)"
        if [[ "$TIER" == "L2" ]]; then
            echo "  [L2/perf]  bench_interleaved_final.py (${L2_BENCH_ROUNDS} rounds) + bench_ustore_vs_dstore.py"
        fi
    fi
    if [[ -n "$DSTORE_REPO" ]]; then
        echo "  [${TIER}/dstore] ${DSTORE_REPO}/tests/shared_rows/tests/run_tiers.sh --tier ${TIER}"
    fi
}

if [[ "$LIST_ONLY" -eq 1 ]]; then
    print_plan
    if [[ -n "$DSTORE_REPO" && -x "$DSTORE_REPO/tests/shared_rows/tests/run_tiers.sh" ]]; then
        bash "$DSTORE_REPO/tests/shared_rows/tests/run_tiers.sh" --tier "$TIER" --list
    fi
    exit 0
fi

run_step() {
    local label="$1"
    shift
    echo ">>> [$TIER] $label"
    if [[ "$DRY_RUN" -eq 1 ]]; then
        printf '    DRY-RUN:'
        printf ' %q' "$@"
        printf '\n'
        return 0
    fi
    "$@"
}

if [[ "$DRY_RUN" -eq 0 ]]; then
    : "${PGHOST:?export PGHOST (local socket dir starting with /)}"
    : "${PGPORT:?export PGPORT}"
    : "${PGDATA:?export PGDATA}"
    mkdir -p "$OUT_DIR/lake_work" "$OUT_DIR/perf"
fi

print_plan

if [[ "$SKIP_BASIC" -eq 0 ]]; then
    run_step "ordinary.py (og_dstore)" \
        env PYTHONDONTWRITEBYTECODE=1 "$PYTHON_BIN" -B "$SCRIPT_DIR/ordinary.py"
    run_step "rows.py (og_dstore_row)" \
        env PYTHONDONTWRITEBYTECODE=1 "$PYTHON_BIN" -B "$SCRIPT_DIR/rows.py"
fi

run_lake_space() {
    local space="$1"
    for mode in layout view aligned; do
        run_step "lake.py ($space / $mode)" \
            env PYTHONDONTWRITEBYTECODE=1 DSTORE_TABLESPACE="$space" \
            "$PYTHON_BIN" -B "$SCRIPT_DIR/lake.py" \
            --mode "$mode" --work "$OUT_DIR/lake_work" \
            --output "$OUT_DIR/lake_${space}_${mode}.json"
    done
    run_step "flashback.py ($space)" \
        env PYTHONDONTWRITEBYTECODE=1 DSTORE_TABLESPACE="$space" \
        "$PYTHON_BIN" -B "$SCRIPT_DIR/flashback.py" \
        --work "$OUT_DIR/lake_work" \
        --output "$OUT_DIR/lake_${space}_flashback.json"
}

if [[ "$SKIP_LAKE" -eq 0 ]]; then
    run_lake_space "og_dstore_row"
    if [[ "$TIER" == "L1" || "$TIER" == "L2" ]]; then
        run_lake_space "og_dstore"
    fi
fi

if [[ "$SKIP_PERF" -eq 0 ]]; then
    run_step "bench_interleaved_final.py (round 1)" \
        env PYTHONDONTWRITEBYTECODE=1 OUT_DIR="$OUT_DIR/perf" \
        BENCH_OUT_FILE="interleaved_r1.json" \
        "$PYTHON_BIN" -B "$SCRIPT_DIR/bench_interleaved_final.py"
    if [[ "$TIER" == "L2" ]]; then
        for r in $(seq 2 "$L2_BENCH_ROUNDS"); do
            run_step "bench_interleaved_final.py (round $r/$L2_BENCH_ROUNDS)" \
                env PYTHONDONTWRITEBYTECODE=1 OUT_DIR="$OUT_DIR/perf" \
                BENCH_OUT_FILE="interleaved_r${r}.json" \
                "$PYTHON_BIN" -B "$SCRIPT_DIR/bench_interleaved_final.py"
        done
        run_step "bench_ustore_vs_dstore.py" \
            env PYTHONDONTWRITEBYTECODE=1 OUT_DIR="$OUT_DIR/perf" \
            "$PYTHON_BIN" -B "$SCRIPT_DIR/bench_ustore_vs_dstore.py"
    fi
fi

if [[ -n "$DSTORE_REPO" ]]; then
    dstore_runner="$DSTORE_REPO/tests/shared_rows/tests/run_tiers.sh"
    if [[ ! -f "$dstore_runner" ]]; then
        echo "Missing DStore tier runner: $dstore_runner" >&2
        exit 2
    fi
    extra_dry=()
    if [[ "$DRY_RUN" -eq 1 ]]; then
        extra_dry=(--dry-run)
    fi
    run_step "DStore multi-write tier $TIER" \
        bash "$dstore_runner" --tier "$TIER" --out-dir "$OUT_DIR/dstore" \
        "${extra_dry[@]}" "${DSTORE_EXTRA_ARGS[@]}"
fi

echo "=== TIER $TIER COMPLETE (out=$OUT_DIR) ==="
