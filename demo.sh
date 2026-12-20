#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Live demo for the defence. One command, about 20 seconds, no internet.
#
#     bash demo.sh
#
# It runs the real Phase 3 pipeline twice over the same cleaned data:
#   1. the MapReduce mapper/combiner/reducer, through Unix pipes
#   2. the same aggregation in Spark SQL
# and shows that both agree.
#
# It needs data/clean/ to be present. That folder is not in git, so run this
# on the machine the pipeline was built on, or run ./run_all.sh first.
# ---------------------------------------------------------------------------
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

PY="${PYTHON:-python}"
BOLD=$'\033[1m'; CYAN=$'\033[36m'; GREEN=$'\033[32m'; RED=$'\033[31m'; OFF=$'\033[0m'

MISSING=0
for f in data/clean/mr_input_full.csv data/clean/station_day.parquet; do
  [ -e "$f" ] || { echo "${RED}Missing ${f}${OFF}"; MISSING=1; }
done
if [ "${MISSING}" = "1" ]; then
  cat <<'MSG'

The cleaned data is not on this machine.

It is deliberately left out of the repository and the submission zip (it is
33 MiB of raw NOAA files plus what we derive from them), so a fresh copy of
the project does not carry it. Two ways to get it:

  1. Unzip demo_data.zip into this folder, so that data/clean/ exists.
     That is the quick way and needs no internet.

  2. Rebuild it from source:  bash run_all.sh
     That re-downloads from NOAA and re-runs the pipeline. It needs
     internet and several minutes.

MSG
  exit 1
fi

# Spark is optional here: part 1 is plain Python and must still run without it.
HAVE_SPARK=1
"${PY}" -c "import pyspark" 2>/dev/null || HAVE_SPARK=0

echo
echo "${BOLD}${CYAN}=====  1. Hadoop MapReduce  =====${OFF}"
echo "mapper -> sort -> combiner -> sort -> reducer, over 262,973 rows"
echo
bash src/phase3_comparison/run_local_streaming.sh

echo
if [ "${HAVE_SPARK}" = "0" ]; then
  echo "${BOLD}${CYAN}=====  2. Spark SQL  =====${OFF}"
  echo "${RED}PySpark is not installed on this machine, so this part is skipped.${OFF}"
  echo "Install it with:  pip install pyspark"
  echo "The Spark results are in results/tables/ and in notebook 03 either way."
  echo
  echo "${BOLD}${GREEN}=====  Done (MapReduce only)  =====${OFF}"
  exit 0
fi

echo "${BOLD}${CYAN}=====  2. The same thing in Spark SQL  =====${OFF}"
echo
"${PY}" - <<'PYEOF'
import sys, time, warnings
warnings.filterwarnings("ignore")
sys.path.insert(0, "src")

t0 = time.time()
from common.spark_utils import build_spark
spark = build_spark("defence-demo", shuffle_partitions=8)
spark.sparkContext.setLogLevel("ERROR")
print(f"  Spark session started in {time.time()-t0:.1f}s\n")

df = spark.read.parquet("data/clean/station_day.parquet")
df.createOrReplaceTempView("station_day")
print(f"  Rows loaded: {df.count():,}\n")

t = time.time()
spark.sql("""
    SELECT governorate,
           COUNT(*)              AS n_days,
           ROUND(AVG(tmax_c), 2) AS mean_tmax,
           ROUND(MAX(tmax_c), 1) AS hottest
    FROM station_day
    WHERE tmax_c IS NOT NULL
    GROUP BY governorate
    ORDER BY mean_tmax DESC
""").show(13, truncate=False)
print(f"  Query took {time.time()-t:.1f}s")
spark.stop()
PYEOF

echo
echo "${BOLD}${GREEN}=====  Done  =====${OFF}"
echo "Both engines computed the same aggregation over the same cleaned data."
echo "The full four-way benchmark is in results/tables/phase3_timing.csv"
echo
