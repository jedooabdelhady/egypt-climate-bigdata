#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Phase 3 - run the MapReduce job on a real Hadoop cluster, reading from and
# writing to HDFS.  Used in the Colab/cluster environment (see colab/).
#
#   bash src/phase3_comparison/run_hadoop_streaming.sh [input_name]
#
# `input_name` defaults to mr_input_full.csv; pass mr_input_10pct.csv etc. to
# reproduce the scalability test.
# ---------------------------------------------------------------------------
set -euo pipefail

INPUT_NAME="${1:-mr_input_full.csv}"
HDFS_BASE="/user/$(whoami)/bda_project"
HDFS_IN="${HDFS_BASE}/input/${INPUT_NAME}"
HDFS_OUT="${HDFS_BASE}/output/mr_${INPUT_NAME%.csv}"
SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

STREAMING_JAR=$(find "${HADOOP_HOME:-/usr/local/hadoop}" -name 'hadoop-streaming*.jar' | head -1)
if [[ -z "${STREAMING_JAR}" ]]; then
  echo "hadoop-streaming jar not found; set HADOOP_HOME" >&2
  exit 1
fi
echo "streaming jar: ${STREAMING_JAR}"

# Remove any previous output directory (Hadoop refuses to overwrite one).
hdfs dfs -rm -r -f "${HDFS_OUT}"

echo "== running MapReduce job with a combiner =="
time hadoop jar "${STREAMING_JAR}" \
  -D mapreduce.job.name="bda_tmax_by_governorate_month" \
  -D mapreduce.job.reduces=2 \
  -files "${SRC_DIR}/mapper.py,${SRC_DIR}/combiner.py,${SRC_DIR}/reducer.py" \
  -input  "${HDFS_IN}" \
  -output "${HDFS_OUT}" \
  -mapper   "python3 mapper.py" \
  -combiner "python3 combiner.py" \
  -reducer  "python3 reducer.py"

echo "== output =="
hdfs dfs -ls "${HDFS_OUT}"
hdfs dfs -cat "${HDFS_OUT}/part-*" | sort | head -20
echo "total output keys: $(hdfs dfs -cat "${HDFS_OUT}/part-*" | wc -l)"
