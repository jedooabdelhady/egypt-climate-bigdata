#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Phase 3 - run exactly the same mapper / combiner / reducer without a Hadoop
# cluster, by reproducing the Streaming contract with Unix pipes:
#
#     map  ->  sort (the shuffle)  ->  combine  ->  sort  ->  reduce
#
# Hadoop Streaming itself feeds stdin/stdout to these same scripts, so the
# output is identical to the cluster run; only the scheduling differs.
#
#   bash src/phase3_comparison/run_local_streaming.sh [input_csv] [output_tsv]
# ---------------------------------------------------------------------------
set -euo pipefail

SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SRC_DIR}/../.." && pwd)"
INPUT="${1:-${ROOT}/data/clean/mr_input_full.csv}"
OUTPUT="${2:-${ROOT}/results/tables/phase3_mapreduce_output.tsv}"
PY="${PYTHON:-python}"

mkdir -p "$(dirname "${OUTPUT}")"
echo "input : ${INPUT}"
echo "output: ${OUTPUT}"

time (
  "${PY}" "${SRC_DIR}/mapper.py"   < "${INPUT}" \
  | LC_ALL=C sort \
  | "${PY}" "${SRC_DIR}/combiner.py" \
  | LC_ALL=C sort \
  | "${PY}" "${SRC_DIR}/reducer.py" > "${OUTPUT}"
)

echo "reduce output keys: $(wc -l < "${OUTPUT}")"
head -5 "${OUTPUT}"
