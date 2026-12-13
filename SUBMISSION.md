# Submission checklist

## Team

| # | الاسم | الرقم الجامعي |
|---|---|---|
| 1 | عبداللطيف عبدالهادي عبداللطيف عثمان | 23011983 |
| 2 | ايمن عبد الوهاب عبد الله احمد | 23011986 |
| 3 | معاذ عصام الدين حسن محمد كاجور | 22012191 |
| 4 | محمود صلاح ابراهيم طلحه | 23012162 |
| 5 | حسن هاشم محمد حسن | 23012159 |
| 6 | مصعب ناجي محجوب بابكر | 23012297 |
| 7 | البراء امير محمد علي | 23012051 |

Seven students, which meets the brief's 7–10 requirement.

Every requirement in the project brief, and where it is satisfied.

## Phase 1 — Problem Definition, Dataset Acquisition & Storage

| Requirement | Where |
|---|---|
| Define a clear real-world problem and explain its significance | Report §1 · `notebooks/01_phase1_problem_and_data.ipynb` |
| Identify at least 5 analytical questions | Report §1.1 — six questions (Q1–Q5 plus the Phase 4 prediction question) |
| Dataset from a public repository, with exact name and URL | Report §2.1 — NOAA GHCN-Daily, Egypt subset; URLs in the table and in `README.md` |
| Recommended minimum 500,000 records or 200 MB | **911,667 observations** (33.4 MiB). The record count is met; the size guideline is not, and the report says so plainly in §2.1 |
| Discuss the Five Vs | Report §2.2 — a paragraph each, specific to this dataset |
| Store the dataset in HDFS and document its storage structure | `hdfs/README.md` (layout, block/replication, small-files problem) · `hdfs/hdfs_setup.sh` (creates it) · Report §2.3 · executed against a real cluster in `colab/BDA_Hadoop_HDFS_Spark.ipynb` |

## Phase 2 — Distributed Data Processing & EDA

| Requirement | Where |
|---|---|
| Data cleaning and preprocessing using PySpark DataFrames | `src/phase2_cleaning_eda/clean.py` · Report §3 |
| Handle missing values, duplicates, invalid records, inconsistencies, outliers | Seven audited stages; row counts per stage in `results/tables/phase2_cleaning_log.csv`. Duplicates and range checks found zero rows — reported as such rather than hidden |
| Feature engineering | `clean.py` → year, month, decade, day-of-year, season, diurnal range, imputed TAVG with provenance flag, hot-day and rain-day indicators, cyclical day-of-year terms, validated lag features |
| PySpark DataFrames **and Spark SQL** for EDA | `src/phase2_cleaning_eda/eda.py` — Q1, Q3 and Q5 use `spark.sql`; Q2 and Q4 use the DataFrame API |
| Aggregations, filtering, joins, statistical analysis | `.summary()` descriptive stats; broadcast join to the station dimension in `clean.py` and an explicit SQL `JOIN` in the Q5 query |
| Visualisations with Python libraries, interpreted | 13 figures in `results/figures/`, each interpreted in the report and in notebook 02 |

## Phase 3 — Distributed Processing & Performance Evaluation

| Requirement | Where |
|---|---|
| Hadoop Streaming with Python: Mapper and Reducer | `src/phase3_comparison/mapper.py` · `reducer.py` |
| Use a Combiner where appropriate | `src/phase3_comparison/combiner.py` — the mapper emits `(sum, count, max)` triples specifically so the aggregation is associative and a combiner is valid; wired in with `-combiner` in `run_hadoop_streaming.sh` |
| Execute the job using HDFS | `src/phase3_comparison/run_hadoop_streaming.sh`, run on a real single-node cluster in `colab/BDA_Hadoop_HDFS_Spark.ipynb`, which also diffs the cluster output against the local run |
| PySpark implementation of the same task | `benchmark.py` → `run_spark_dataframe()` and `run_spark_rdd()` |
| Compare correctness and execution time of both | `results/tables/phase3_correctness.csv` (all keys identical) · `phase3_timing.csv` |
| Compare Pandas, Hadoop MapReduce, PySpark RDDs and PySpark DataFrames | All four in `benchmark.py`; table in Report §5.3 |
| Equivalent datasets and workloads | All four read the same headerless CSV produced by `export_mr_input.py` |
| Sampling allowed, limitations documented | Deterministic samples (seed 42) at 10 / 25 / 50 %; limitations in Report §5.4 |
| Test different input sizes for scalability | Four input sizes × three repeats; `results/figures/phase3_scalability.png` |
| Present and interpret with tables or charts | Report §5.3–5.4 · two figures |

## Phase 4 — Advanced Analytics

Track chosen: **Machine Learning using MLlib**.

| Requirement | Where |
|---|---|
| Define a relevant ML problem | Report §6.1 — next-day maximum temperature, with a persistence baseline |
| Prepare features using PySpark MLlib | `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `StandardScaler` in a `Pipeline` |
| Implement and compare at least two suitable algorithms | Three: Linear Regression, Random Forest, Gradient-Boosted Trees |
| Evaluate using appropriate metrics | RMSE, MAE, R² on a chronological hold-out — `results/tables/phase4_model_comparison.csv` |
| Interpret the results | Report §6.2 — including why linear regression is the recommended model despite GBT scoring best |
| *(extra)* Unsupervised analysis | K-Means station clustering, k chosen by silhouette — Report §6.3 |

## Analytical Insights & Recommendations

| Requirement | Where |
|---|---|
| Evidence-based answers to the original questions | Report §4.1–4.5, one subsection per question |
| At least 5 meaningful insights | Report §7.1 — five, each with its supporting number |
| Clear interpretation in context | Throughout §4–§6; §4.6 explains the station-panel correction that the headline numbers depend on |
| At least 3 practical recommendations | Report §7.2 — three, each tied to a measured result |

## Deliverables

| Requirement | Where |
|---|---|
| Report, PDF, 10–14 pages | `report/BDA_Final_Report.pdf` — **13 pages** |
| Title page & abstract | Page 1 |
| Problem definition, dataset profile & HDFS structure (with URL and Five Vs) | §1–§2 |
| Cleaning, preprocessing & exploratory visualisations | §3–§4 |
| Distributed processing & performance evaluation, full comparison | §5 |
| Advanced analytics | §6 |
| Insights, recommendations, limitations & conclusion | §7 |
| Clean, **executed** Jupyter notebooks with preserved cell outputs | `notebooks/` — four notebooks, 45 cell outputs, zero errors |
| Python scripts including Hadoop Streaming mapper.py and reducer.py | `src/` — plus `combiner.py` |
| Full pipeline covered | `run_all.sh` runs all eight stages end to end |
| Terminal execution logs | `results/logs/` — one log per stage, written by `run_all.sh` |
| Clean `spark.stop()` shutdown | Every script that opens a session calls `spark.stop()` before returning |
| List of required libraries and setup instructions | `requirements.txt` · `README.md` → "Running it" |

## Before you submit

1. **Check the repository URL.** `REPO_URL` in `report/make_report.py` and the links in
   `README.md` and `colab/BDA_Hadoop_HDFS_Spark.ipynb` assume
   `github.com/jedooabdelhady/egypt-climate-bigdata`.
2. **Zip the folder** for the submission form. The raw data is deliberately excluded —
   `src/phase1_acquisition/download_noaa.py` reproduces it from NOAA in about a minute.
