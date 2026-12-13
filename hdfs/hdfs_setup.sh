#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Phase 1 - load the dataset into HDFS and create the documented directory
# layout.  Run on any machine with a working Hadoop installation (the Colab
# notebook in colab/ sets one up from scratch).
#
#   bash hdfs/hdfs_setup.sh
# ---------------------------------------------------------------------------
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BASE="/user/$(whoami)/bda_project"

echo "== creating the HDFS layout under ${BASE} =="
hdfs dfs -mkdir -p "${BASE}/raw/ghcnd_egypt"
hdfs dfs -mkdir -p "${BASE}/clean/station_day"
hdfs dfs -mkdir -p "${BASE}/clean/observations_long"
hdfs dfs -mkdir -p "${BASE}/input"
hdfs dfs -mkdir -p "${BASE}/output"
hdfs dfs -mkdir -p "${BASE}/reference"

echo "== uploading the 23 raw station files =="
hdfs dfs -put -f "${ROOT}"/data/raw/*.csv        "${BASE}/raw/ghcnd_egypt/"
hdfs dfs -put -f "${ROOT}"/data/stations_egypt.csv "${BASE}/reference/"

echo "== uploading the flat MapReduce inputs =="
hdfs dfs -put -f "${ROOT}"/data/clean/mr_input_*.csv "${BASE}/input/" 2>/dev/null || \
  echo "   (run src/phase3_comparison/export_mr_input.py first for the MR inputs)"

# HDFS replication: 3 on a real cluster, 1 on a single-node sandbox.
hdfs dfs -setrep -R 1 "${BASE}" >/dev/null 2>&1 || true

echo
echo "== resulting layout =="
hdfs dfs -ls -R "${BASE}" | awk '{print $1, $3, $5, $8}'
echo
echo "== space used =="
hdfs dfs -du -s -h "${BASE}"
echo
echo "== block report for one raw file =="
hdfs fsck "${BASE}/raw/ghcnd_egypt/EG000062306.csv" -files -blocks 2>/dev/null | tail -12 || true
