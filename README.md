# Egypt Climate Analytics — Big Data Analytics Final Project

An end-to-end big-data pipeline over **143 years of NOAA daily weather
observations for Egypt** (1884–2026): ingestion into HDFS, distributed cleaning
and exploratory analysis with PySpark, the same aggregation implemented four
ways and benchmarked, and temperature prediction with Spark MLlib.

| | |
|---|---|
| **Dataset** | NOAA GHCN-Daily — Egypt subset (23 stations) |
| **Source** | https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily |
| **Records** | 911,667 observations → 909,787 after cleaning → 311,323 station-days |
| **Period** | 1884-01-01 → 2026-12-05 |
| **Raw size** | 33.4 MiB (not committed — reproduce with one script) |
| **Stack** | Python 3.14 · PySpark 4.3 · Hadoop Streaming · Spark MLlib · Java 17 |

---

## Headline findings

1. **Nights are warming four times faster than days.** On a balanced panel of
   the seven stations reporting in both 1961–1990 and 1996–2025, mean daily
   *maximum* temperature rose **0.33 °C** while mean daily *minimum* rose
   **1.35 °C**. The day–night range narrowed by 0.96 °C at every station
   measured.
2. **Extreme heat has roughly doubled.** Days reaching 40 °C went from 18.7 to
   32.2 per station per year. Aswan went from 72 to **100 days a year** at or
   above 40 °C; Kharga from 43 to 79.
3. **Egypt is not one climate.** Mean daily maximum spans **8.9 °C** between
   the Upper Nile Valley (34.0 °C) and the North Coast (25.1 °C) — a national
   average is close to meaningless for planning.
4. **Rain is concentrated in space and time.** 84.7 % of all rainfall falls
   between October and March, and Matrouh receives 117 mm a year against
   Aswan's 15 mm.
5. **At 10 MiB, pandas beats Spark — and that is the point.** All four
   implementations agree exactly on all 7,520 output keys, but pandas runs the
   full aggregation in 0.248 s against Spark DataFrames' 0.534 s.
   Spark's runtime is *flat* as the input grows tenfold while MapReduce's grows
   linearly, and PySpark RDDs are 11× slower than PySpark DataFrames for
   identical logic, so the ranking inverts well before the data stops fitting in
   memory.

Full evidence, interpretation and recommendations: [`report/`](report/).

---

## Repository layout

```
big-data-project/
├── README.md
├── requirements.txt
├── run_all.sh                     reproduce every result from scratch
├── data/
│   ├── stations_egypt.csv         23-station dimension table (committed)
│   └── raw/ clean/                generated, git-ignored
├── src/
│   ├── common/                    Spark session helpers, station metadata,
│   │                              notebook builder
│   ├── phase1_acquisition/        download_noaa.py
│   ├── phase2_cleaning_eda/       clean.py · eda.py · insights.py
│   ├── phase3_comparison/         mapper.py · combiner.py · reducer.py
│   │                              benchmark.py · run_*.sh · export_mr_input.py
│   └── phase4_mllib/              ml_models.py
├── notebooks/                     four executed notebooks, outputs preserved
├── colab/                         runs the real Hadoop + HDFS job in Colab
├── hdfs/                          HDFS layout documentation + setup script
├── results/
│   ├── figures/                   13 charts
│   ├── tables/                    all result tables as CSV
│   └── logs/                      terminal execution logs
└── report/                        final report (10–14 pages)
```

---

## The four phases

### Phase 1 — Problem, acquisition, HDFS storage
`src/phase1_acquisition/download_noaa.py` pulls all 23 Egyptian station files
from NOAA with retry/back-off. `hdfs/hdfs_setup.sh` creates the documented HDFS
layout and uploads them; [`hdfs/README.md`](hdfs/README.md) explains the
structure, the small-files problem these 0.2–3.3 MiB files create, and the
replication settings.

### Phase 2 — Cleaning and EDA with PySpark
`clean.py` reshapes the per-station files (**each has a different column set**)
into one tidy observation table and runs seven audited cleaning stages: missing
values, NOAA quality flags, unit conversion from tenths, duplicates,
range validity, per-station-month IQR outliers, and TMAX ≥ TMIN consistency.
Every stage's surviving row count is written to
`results/tables/phase2_cleaning_log.csv`.

`eda.py` answers the five analytical questions with the DataFrame API and Spark
SQL, including a broadcast join against the station dimension.

`insights.py` recomputes every trend on a **balanced panel** of stations that
reported in both comparison windows — the raw national series is dominated by
the fact that the station network itself changed, not by climate.

### Phase 3 — MapReduce vs Spark
One task — mean and maximum TMAX per governorate per month — implemented four
ways and benchmarked at four input sizes with three repeats each:

| Input | pandas | Hadoop MapReduce | PySpark RDD | PySpark DataFrame |
|---|---|---|---|---|
| 26,297 rows | **0.171 s** | 0.260 s | 5.692 s | 0.591 s |
| 65,743 rows | **0.201 s** | 0.471 s | 5.519 s | 0.521 s |
| 131,486 rows | **0.203 s** | 0.751 s | 5.814 s | 0.601 s |
| 262,973 rows | **0.248 s** | 1.169 s | 5.952 s | 0.534 s |

All four return identical results for all 7,520 keys
(`results/tables/phase3_correctness.csv`). Spark session start-up (24.2 s)
is measured separately and excluded, so these are compute times.

The mapper emits `(sum, count, max)` triples, which makes the aggregation
associative and lets `combiner.py` run as a genuine map-side combiner with the
reducer unchanged.

### Phase 4 — Spark MLlib
Predicting daily maximum temperature from location, season, same-day minimum
and two lagged maxima, validated on a **chronological** split (train ≤ 2014,
test ≥ 2015) against a persistence baseline:

| Model | RMSE °C | MAE °C | R² | Train |
|---|---|---|---|---|
| Persistence baseline ("same as yesterday") | 2.377 | 1.658 | 0.907 | — |
| Linear Regression | 2.259 | 1.659 | 0.916 | 4.1 s |
| Random Forest | 2.207 | 1.616 | 0.920 | 19.7 s |
| Gradient-Boosted Trees | **2.206** | **1.614** | **0.920** | 35.3 s |

Gradient boosting wins by 0.05 °C — less than the instruments' own
0.1 °C resolution — for 8.6× the training time, so linear regression is the
recommended model.

K-Means on each station's monthly climatology recovers Egypt's three climate
zones (silhouette 0.752 at k=3) without ever seeing the governorate labels.

---

## Running it

### Requirements
* Python 3.10–3.14 (tested on 3.14.4)
* Java 17+ on `PATH` with `JAVA_HOME` set (Spark 4.x requires it)
* ~1 GB free disk for the raw data and Spark's temporary files

```bash
pip install -r requirements.txt
```

### Everything, in order

```bash
bash run_all.sh
```

That runs acquisition → cleaning → EDA → insights → MapReduce export →
MapReduce job → benchmark → MLlib, writing a terminal log for each step into
`results/logs/`. Expect roughly 10–15 minutes on a laptop.

### Step by step

```bash
python src/phase1_acquisition/download_noaa.py        # ~35 MiB from NOAA
python src/phase2_cleaning_eda/clean.py               # tidy + clean -> Parquet
python src/phase2_cleaning_eda/eda.py                 # Q1-Q5 tables + charts
python src/phase2_cleaning_eda/insights.py            # balanced-panel trends
python src/phase3_comparison/export_mr_input.py       # flat MR inputs
bash   src/phase3_comparison/run_local_streaming.sh   # map|sort|combine|sort|reduce
python src/phase3_comparison/benchmark.py             # four-way benchmark
python src/phase4_mllib/ml_models.py                  # MLlib models + clustering
```

### With a real Hadoop cluster

```bash
bash hdfs/hdfs_setup.sh                                    # create layout, upload
bash src/phase3_comparison/run_hadoop_streaming.sh         # hadoop jar … -combiner …
```

No Hadoop to hand? [`colab/`](colab/) installs Hadoop 3.3.6 and Spark in a
Google Colab runtime, formats a single-node HDFS, and runs the same scripts
unmodified.

### Notebooks

`notebooks/` holds four executed notebooks with their outputs preserved, one
per phase. Rebuild and re-execute them with:

```bash
python src/common/make_notebooks.py
```

---

## Platform notes

**Windows.** Spark reads local files fine but `DataFrame.write` goes through
Hadoop's native Windows shim (`winutils.exe` / `hadoop.dll`), which is not
installed here. `src/common/spark_utils.py` detects this and falls back to
writing through pandas; the written tables are identical. On Linux, macOS or a
real cluster the native Spark writer is used automatically — no code change.

**Hadoop.** The MapReduce job is written for Hadoop Streaming and runs
unmodified on a cluster. For local verification `run_local_streaming.sh`
reproduces the Streaming contract (`map | sort | combine | sort | reduce`) with
Unix pipes, driving the *same* `mapper.py`, `combiner.py` and `reducer.py`.

---

## Data licence and attribution

GHCN-Daily is a work of the U.S. Government and is in the public domain.

> Menne, M.J., I. Durre, R.S. Vose, B.E. Gleason, and T.G. Houston, 2012: An
> overview of the Global Historical Climatology Network-Daily Database.
> *Journal of Atmospheric and Oceanic Technology*, 29, 897-910.

Raw data is not redistributed in this repository; `download_noaa.py` fetches it
from NOAA directly.
