#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Reproduce every result in this repository from scratch.
# Each step's terminal output is saved to results/logs/ as required by the
# project deliverables.
#
#   bash run_all.sh
# ---------------------------------------------------------------------------
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT}"
LOGS="${ROOT}/results/logs"
mkdir -p "${LOGS}"
PY="${PYTHON:-python}"

step () {
  local name="$1"; shift
  echo
  echo "============================================================"
  echo "  ${name}"
  echo "  started $(date '+%Y-%m-%d %H:%M:%S')"
  echo "============================================================"
  { time "$@" ; } 2>&1 | tee "${LOGS}/${name}.log"
  echo "  finished $(date '+%Y-%m-%d %H:%M:%S')"
}

step "01_phase1_download"        ${PY} src/phase1_acquisition/download_noaa.py
step "02_phase2_clean"           ${PY} src/phase2_cleaning_eda/clean.py
step "03_phase2_eda"             ${PY} src/phase2_cleaning_eda/eda.py
step "04_phase2_insights"        ${PY} src/phase2_cleaning_eda/insights.py
step "05_phase3_export_input"    ${PY} src/phase3_comparison/export_mr_input.py
step "06_phase3_mapreduce"       bash src/phase3_comparison/run_local_streaming.sh
step "07_phase3_benchmark"       ${PY} src/phase3_comparison/benchmark.py --repeats 3
step "08_phase4_mllib"           ${PY} src/phase4_mllib/ml_models.py

echo
echo "All phases complete. Logs in results/logs/, tables in results/tables/,"
echo "figures in results/figures/."
