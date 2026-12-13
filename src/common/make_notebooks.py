#!/usr/bin/env python3
"""
Build the four phase notebooks from a single source of truth, then execute them
so that the committed `.ipynb` files carry real cell outputs.

    python src/common/make_notebooks.py          # build + execute
    python src/common/make_notebooks.py --build  # build only
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import nbformat as nbf

ROOT = Path(__file__).resolve().parents[2]
NB_DIR = ROOT / "notebooks"

HEADER = """import sys, os
from pathlib import Path
ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
sys.path.insert(0, str(ROOT / "src"))
os.chdir(ROOT)
from IPython.display import Image, display
import pandas as pd
pd.set_option("display.width", 160)
pd.set_option("display.max_columns", 40)
print("project root:", ROOT)"""


def nb(cells) -> nbf.NotebookNode:
    notebook = nbf.v4.new_notebook()
    notebook.cells = [
        nbf.v4.new_markdown_cell(src) if kind == "md" else nbf.v4.new_code_cell(src)
        for kind, src in cells
    ]
    notebook.metadata = {
        "kernelspec": {"display_name": "Python 3", "language": "python",
                       "name": "python3"},
        "language_info": {"name": "python", "version": sys.version.split()[0]},
    }
    return notebook


# --------------------------------------------------------------------------- #
NOTEBOOK_01 = [
    ("md", """# Phase 1 — Problem Definition, Dataset Acquisition & Storage

**Big Data Analytics — Final Project**

## 1.1 The problem

Egypt's population, agriculture and electricity grid are concentrated in a
narrow strip along the Nile and the Mediterranean coast, and all three are
sensitive to heat. Peak electricity demand is driven by summer cooling load;
irrigation demand is driven by evaporation; and outdoor labour, which is a
large share of Egyptian employment, is limited by extreme heat days.

Egypt has more than a century of daily weather observations, but they are
published as one file per station, with inconsistent columns, values stored in
tenths of a degree, embedded quality flags, and long gaps. Nobody can answer
"how much hotter is Aswan in August than it was thirty years ago?" without
first processing the whole archive.

**This project builds an end-to-end pipeline that turns the raw NOAA archive
for Egypt into governorate-level climate evidence, and measures what
distributed processing actually buys at this data size.**

## 1.2 The five analytical questions

1. **Q1 — Trend.** How have mean daily maximum and minimum temperatures changed
   across Egypt over the last century, and which stations warmed fastest?
2. **Q2 — Geography.** How does the monthly temperature climatology differ
   between governorates, and how large is the coast-to-desert gap?
3. **Q3 — Extremes.** How has the frequency of extreme heat days (TMAX ≥ 40 °C)
   changed by decade and by climate region?
4. **Q4 — Diurnal range.** How does the day–night temperature range (TMAX−TMIN)
   vary by region and season, and is it narrowing over time?
5. **Q5 — Water.** How is rainfall distributed across governorates and seasons,
   and how many rain days does each governorate actually get?

A sixth, predictive question is answered in Phase 4: *can tomorrow's maximum
temperature be predicted from location, season and recent observations, and
does a machine-learned model beat the naive "same as yesterday" forecast?*

## 1.3 The dataset

| | |
|---|---|
| **Name** | Global Historical Climatology Network — Daily (GHCN-Daily), Egypt subset |
| **Publisher** | NOAA National Centers for Environmental Information (NCEI) |
| **Landing page** | https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily |
| **Per-station access** | https://www.ncei.noaa.gov/data/global-historical-climatology-network-daily/access/ |
| **Station index** | https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-stations.txt |
| **Licence** | Public domain (U.S. Government work) |
| **Subset used** | All 23 stations whose GHCN identifier begins with `EG` |
| **Period** | 1884-01-01 → 2026-12-05 |
| **Raw size** | 33.4 MiB across 23 CSV files |
| **Records** | **911,667 observations** (one record = one station × one day × one measured element) |

The 500,000-record guideline is met at the observation grain, which is
GHCN-Daily's own native record definition: the archive is distributed as
`(station, date, element, value, flags)` tuples, and the per-station CSV is
merely a pivoted view of them. Phase 2 reshapes the files back to that grain."""),
    ("code", HEADER),
    ("code", """from common.stations import STATION_META, NOAA_ACCESS_URL, NOAA_LANDING_PAGE

print("Egyptian GHCN-Daily stations:", len(STATION_META))
print("Source:", NOAA_LANDING_PAGE)
stations = pd.DataFrame(
    [(sid, *meta) for sid, meta in sorted(STATION_META.items())],
    columns=["station_id", "station_name", "governorate", "climate_region"],
)
stations"""),
    ("md", """### Acquisition

`src/phase1_acquisition/download_noaa.py` downloads each station file with
retry/back-off and skips files already present, so the cell below is safe to
re-run. Raw data is **not** committed to the repository — only this script and
the source URL are."""),
    ("code", """import subprocess, sys
print(subprocess.run([sys.executable, "src/phase1_acquisition/download_noaa.py"],
                     capture_output=True, text=True).stdout)"""),
    ("code", """raw = sorted((ROOT / "data" / "raw").glob("EG*.csv"))
total_bytes = sum(p.stat().st_size for p in raw)
rows = sum(sum(1 for _ in p.open(encoding="utf-8")) - 1 for p in raw)
print(f"files        : {len(raw)}")
print(f"raw size     : {total_bytes:,} bytes ({total_bytes/1_048_576:.1f} MiB)")
print(f"station-days : {rows:,}")"""),
    ("md", """### The schema problem

NOAA emits **a different column set per station**: a station that never
recorded an average temperature has no `TAVG` column at all. A naive
`spark.read.csv(directory)` would apply the first file's header to all 23 files
and silently misalign the data. Phase 2 reads each file separately and
null-fills the missing elements before the union."""),
    ("code", """for p in raw[:6]:
    print(f"{p.stem}: {p.open(encoding='utf-8').readline().strip()}")
print("...")
header_sets = {p.open(encoding="utf-8").readline().strip() for p in raw}
print(f"\\n{len(header_sets)} distinct header layouts across {len(raw)} files")"""),
    ("md", """## 1.4 The Five Vs

**Volume.** 911,667 cleaned observations over 143 years, 33.4 MiB raw. This is
large for a single analyst's spreadsheet and small for a Hadoop cluster — which
is precisely why Phase 3's benchmark is informative rather than a foregone
conclusion. The full GHCN-Daily archive (all countries) is ~130,000 stations
and over 3 billion observations, roughly 12 GB compressed; the pipeline here is
written so that only the input path changes to scale to it.

**Velocity.** GHCN-Daily is updated daily, with each station's file rewritten
as new observations and late corrections arrive. The project treats it as a
batch archive, but the daily update cadence is what makes a scheduled, automated
pipeline worthwhile rather than a one-off script.

**Variety.** Semi-structured CSV with a per-station variable schema; numeric
measurements stored as scaled integers; three independent flag fields packed
into one comma-separated string per element; a fixed-width station index that
has to be parsed by column position; and a manually curated governorate
dimension. Five different parsing strategies in one dataset.

**Veracity.** This is the dominant V here. 26.8 % of the possible
station×date×element slots are empty; NOAA's own quality-assurance flags mark
records that failed consistency checks; values arrive in tenths of a degree so
an unconverted field is wrong by a factor of ten; stations appear and disappear
across the record, so a naive national average measures *which stations were
switched on*, not the climate. Phase 2 addresses each of these explicitly, and
the insight step re-computes every trend on a balanced panel of stations.

**Value.** Governorate-level evidence on warming, extreme-heat frequency and
rainfall for a country where that evidence drives electricity planning,
irrigation scheduling and occupational-heat policy.

## 1.5 HDFS storage

See [`hdfs/README.md`](../hdfs/README.md) for the full documented layout and
the block/replication discussion; `hdfs/hdfs_setup.sh` creates it and uploads
the data. The structure separates immutable raw data, the cleaned Parquet
tables, the flat MapReduce inputs, and the job outputs."""),
    ("code", """print((ROOT / "hdfs" / "README.md").read_text(encoding="utf-8")[:2200])"""),
]

NOTEBOOK_02 = [
    ("md", """# Phase 2 — Distributed Data Processing & Exploratory Data Analysis

Cleaning and EDA with **PySpark DataFrames and Spark SQL**.

## 2.1 The cleaning pipeline

`src/phase2_cleaning_eda/clean.py` runs seven documented stages. Every stage
records how many rows survived, so the cleaning log below is auditable."""),
    ("code", HEADER),
    ("code", """import subprocess, sys
res = subprocess.run([sys.executable, "src/phase2_cleaning_eda/clean.py"],
                     capture_output=True, text=True)
print("\\n".join(l for l in res.stdout.splitlines() if l.strip()))"""),
    ("code", """log = pd.read_csv(ROOT / "results/tables/phase2_cleaning_log.csv")
log"""),
    ("md", """**Reading the log.**

* `00 → 01` removes 333,834 empty slots (26.8 %). These are not errors: a
  station that measures TMAX and TMIN but not TAVG produces an empty TAVG slot
  every single day.
* `01 → 02` drops 259 values whose NOAA quality flag is non-blank, i.e. values
  that failed NOAA's own QA checks (for example a July maximum flagged `O`,
  climatological outlier).
* `03` converts tenths of °C to °C and tenths of mm to mm. Skipping this single
  step would report Cairo summers at 350 °C.
* `04` and `05` find **zero** duplicates and **zero** out-of-range values. That
  is a real result, not a missing check: GHCN-Daily is already de-duplicated and
  range-checked upstream. The checks stay in the pipeline because they are
  cheap and they would catch a regression in the ingestion step.
* `06` removes 1,620 statistical outliers using Tukey fences on the IQR,
  computed **within each station-element-month group** so that an ordinary
  August maximum in Aswan is not flagged merely because it is extreme relative
  to a January in Alexandria.
* `07` is the pivot back to one row per station-day, after rejecting any day
  where TMAX < TMIN."""),
    ("code", """miss = pd.read_csv(ROOT / "results/tables/phase2_missingness.csv")
miss"""),
    ("md", """## 2.2 Exploratory analysis

`src/phase2_cleaning_eda/eda.py` answers Q1–Q5 with a mixture of the DataFrame
API and Spark SQL, including a broadcast join against the station dimension
table."""),
    ("code", """res = subprocess.run([sys.executable, "src/phase2_cleaning_eda/eda.py"],
                     capture_output=True, text=True)
print("\\n".join(l for l in res.stdout.splitlines() if l.strip()))"""),
    ("code", """pd.read_csv(ROOT / "results/tables/phase2_descriptive_stats.csv")"""),
    ("md", "### Q1 — a century of temperature"),
    ("code", """display(Image(filename=str(ROOT / "results/figures/q1_national_temperature_trend.png")))
display(Image(filename=str(ROOT / "results/figures/q1_region_temperature_trend.png")))"""),
    ("md", """The raw national series rises sharply, but **it must not be read as a
warming estimate**: the set of reporting stations changes completely across the
record. Before 1958 the archive is dominated by Delta and Cairo stations; after
1957 it is dominated by desert stations at Kharga, Dakhla and Siwa, which are
simply hotter places. The apparent jump is largely a change of sampling.

Section 2.5 recomputes the trend on a balanced panel, which is the number the
report actually quotes."""),
    ("md", "### Q2 — monthly climatology by governorate"),
    ("code", """display(Image(filename=str(ROOT / "results/figures/q2_monthly_climatology_heatmap.png")))"""),
    ("md", "### Q3 — extreme heat days"),
    ("code", """display(Image(filename=str(ROOT / "results/figures/q3_hot_days_by_decade.png")))
pd.read_csv(ROOT / "results/tables/q3_hot_days_national.csv")"""),
    ("md", "### Q4 — diurnal temperature range"),
    ("code", """display(Image(filename=str(ROOT / "results/figures/q4_diurnal_range.png")))"""),
    ("md", "### Q5 — rainfall"),
    ("code", """display(Image(filename=str(ROOT / "results/figures/q5_rainfall_by_governorate.png")))
pd.read_csv(ROOT / "results/tables/q5_rainfall_by_governorate.csv")"""),
    ("md", """## 2.5 Correcting for the changing station panel

`src/phase2_cleaning_eda/insights.py` compares two WMO-style 30-year windows
(1961–1990 against 1996–2025) using **only the stations that reported in
both**. This is the trend estimate the report quotes."""),
    ("code", """res = subprocess.run([sys.executable, "src/phase2_cleaning_eda/insights.py"],
                     capture_output=True, text=True)
print("\\n".join(l for l in res.stdout.splitlines() if l.strip()))"""),
    ("code", """display(Image(filename=str(ROOT / "results/figures/insight_balanced_warming.png")))
pd.read_csv(ROOT / "results/tables/insight_balanced_panel.csv")"""),
    ("code", """import json
findings = json.loads((ROOT / "results/tables/key_findings.json").read_text())
pd.Series(findings).to_frame("value")"""),
    ("md", """**The headline result.** Across the seven stations that reported in both
windows, mean daily **maximum** temperature rose 0.33 °C while mean daily
**minimum** temperature rose 1.35 °C — four times as fast. The day–night range
narrowed by 0.96 °C. Nights are warming far faster than days, which is the
signature of increased humidity, aerosol loading and urban heat retention
rather than of a uniform shift in solar input. It also matters practically:
overnight temperature is what determines whether a building, a body or a crop
gets to shed the day's heat."""),
]

NOTEBOOK_03 = [
    ("md", """# Phase 3 — Distributed Processing & Performance Evaluation

## 3.1 The shared task

> For every (governorate, year-month): the number of observed days, the mean
> daily maximum temperature, and the highest daily maximum temperature.

Implemented four times — pandas, Hadoop MapReduce (Streaming), PySpark RDD and
PySpark DataFrame — against byte-identical input, so the outputs can be
compared key by key."""),
    ("code", HEADER),
    ("md", """## 3.2 The MapReduce implementation

The mapper emits a `(sum, count, max)` triple rather than a bare temperature.
That makes the aggregation associative and commutative, which is exactly the
property Hadoop requires before it is allowed to run a **combiner** — and it
lets the combiner and the reducer share their aggregation logic."""),
    ("code", """for name in ("mapper.py", "combiner.py", "reducer.py"):
    print("=" * 72, f"\\n{name}\\n", "=" * 72)
    print((ROOT / "src/phase3_comparison" / name).read_text(encoding="utf-8"))"""),
    ("md", """### Running it

On a cluster this is `hadoop jar hadoop-streaming.jar -mapper … -combiner …
-reducer …` reading from HDFS (`src/phase3_comparison/run_hadoop_streaming.sh`,
executed in the Colab notebook). Hadoop Streaming's contract is simply
*map → sort → combine → sort → reduce* over stdin/stdout, so the identical
scripts can be driven by Unix pipes for local verification."""),
    ("code", """import subprocess
out = subprocess.run(["bash", "src/phase3_comparison/run_local_streaming.sh"],
                     capture_output=True, text=True)
print(out.stdout, out.stderr)"""),
    ("code", """mr = pd.read_csv(ROOT / "results/tables/phase3_mapreduce_output.tsv", sep="\\t",
                 names=["governorate", "year_month", "n_days", "mean_tmax", "max_tmax"])
print(f"{len(mr):,} output keys")
mr.head(10)"""),
    ("md", """## 3.3 Four-way benchmark

Each implementation runs three times per input size and the median is reported.
Spark's JVM start-up is measured once and **excluded** from the per-run
timings, so the comparison is of the computation rather than of process
start-up — the fair comparison, and also the less flattering one for Spark."""),
    ("code", """import sys
res = subprocess.run([sys.executable, "src/phase3_comparison/benchmark.py",
                      "--repeats", "3"], capture_output=True, text=True)
print("\\n".join(l for l in res.stdout.splitlines() if l.strip()))"""),
    ("code", """pd.read_csv(ROOT / "results/tables/phase3_correctness.csv")"""),
    ("code", """pd.read_csv(ROOT / "results/tables/phase3_timing.csv")"""),
    ("code", """display(Image(filename=str(ROOT / "results/figures/phase3_runtime_comparison.png")))
display(Image(filename=str(ROOT / "results/figures/phase3_scalability.png")))"""),
    ("md", """## 3.4 Interpretation

**Correctness.** All four implementations return the same 7,520 keys with
identical counts, means (to 1e-4) and maxima. The aggregation is correct in
every framework; what differs is only cost.

**At this data size, pandas wins outright** on the full 263k rows — see the
timing table printed above for this run's exact figures. That is the honest
finding, and it is the expected one: 10 MiB fits comfortably in memory, so every
distributed framework is paying coordination costs for parallelism it does not
need.

**But the slopes are what matter.** Between the 10 % and 100 % inputs the data
grows tenfold, and across every run of this benchmark:

* pandas grows slightly — it is reading ten times as much CSV
* Hadoop MapReduce grows roughly **linearly** in input size
* PySpark DataFrame stays **flat**, or even falls, because at these sizes the
  runtime is dominated by fixed query-planning and task-scheduling overhead,
  not by the data

Spark DataFrames overtake MapReduce around the 50 % input and the gap widens from
there. Extrapolating the measured slopes, Spark's near-constant overhead is
amortised once the input passes roughly 1–2 GB — at which point pandas has run
out of memory on this machine and is no longer a candidate at all.

(The absolute seconds vary by a few per cent between runs on a laptop, which is
why the narrative here describes the *shape* of the curves; the cell output above
is the authoritative measurement for this execution.)

**RDD versus DataFrame: an order-of-magnitude gap in the same engine.** The RDD
implementation is the slowest of all four, and essentially flat. Every record crosses the
JVM↔Python boundary to be pickled, processed by a Python worker and unpickled.
The DataFrame version expresses the same logic declaratively, so Catalyst
compiles it to JVM bytecode and no Python process touches the rows. This is the
single most important practical lesson in the comparison: *in PySpark, staying
inside the DataFrame API is worth more than any amount of cluster tuning.*

**Why MapReduce scales linearly and loses.** It writes the map output to disk,
sorts it, and reads it back before reducing. The combiner cuts the sorted volume
substantially — without it the shuffle would carry one record per station-day
instead of one per (governorate, month) per split — but the disk round-trip is
unavoidable. Spark keeps the equivalent intermediate state in memory. That
single architectural difference is why Spark displaced MapReduce for iterative
and interactive analytics.

**Limitations of this benchmark.** It runs in Spark `local[*]` on one laptop,
so it measures framework overhead rather than cluster parallelism — there is no
network shuffle and no data locality. The MapReduce timing uses the Streaming
contract driven by Unix pipes, so it excludes YARN scheduling and HDFS I/O; a
real cluster run adds seconds of fixed job-submission cost, which would make
MapReduce look *worse*, not better, at this scale. The scalability samples are
deterministic (`seed=42`) and preserve the key distribution, so the 10 %, 25 %
and 50 % runs produce nearly the same number of output keys as the full run."""),
]

NOTEBOOK_04 = [
    ("md", """# Phase 4 — Advanced Analytics with Spark MLlib

Track chosen: **Machine Learning using MLlib**.

## 4.1 The problem

> Predict a station's daily maximum temperature from its location, the time of
> year, the same day's minimum temperature and rainfall, and the two preceding
> days' maxima.

Three algorithms are compared against a **persistence baseline** — "tomorrow
will be like today" — which is the forecast a model has to beat before it is
worth anything. Reporting R² against a mean-prediction baseline instead would
flatter the models; temperature is strongly autocorrelated, so predicting
yesterday's value already explains 90 % of the variance.

**Validation is chronological, not random.** Training uses 1961–2014, testing
uses 2015 onward. A random split would let the model see Tuesday and Thursday
while predicting Wednesday, which in a lag-feature time series is leakage that
inflates every metric."""),
    ("code", HEADER),
    ("code", """import subprocess, sys
res = subprocess.run([sys.executable, "src/phase4_mllib/ml_models.py"],
                     capture_output=True, text=True)
print("\\n".join(l for l in res.stdout.splitlines() if l.strip()))"""),
    ("md", "## 4.2 Model comparison"),
    ("code", """pd.read_csv(ROOT / "results/tables/phase4_model_comparison.csv")"""),
    ("code", """display(Image(filename=str(ROOT / "results/figures/phase4_model_comparison.png")))"""),
    ("md", """**Results.** All three models beat the persistence baseline, and the two
tree ensembles are indistinguishable from each other:

| Model | RMSE (°C) | MAE (°C) | R² |
|---|---|---|---|
| Persistence baseline | 2.377 | 1.658 | 0.907 |
| Linear Regression | 2.259 | 1.659 | 0.916 |
| Random Forest | 2.207 | 1.616 | 0.920 |
| Gradient-Boosted Trees | **2.206** | **1.614** | **0.920** |

The accuracy figures are deterministic (every estimator is seeded); training
times vary between runs and are in the table printed above.

The gradient-boosted model is the most accurate, but it takes **roughly nine
times longer to train than linear regression to buy a 0.05 °C improvement in
RMSE** — well inside the measurement noise of the instruments themselves, which
report to 0.1 °C. On this problem, the honest recommendation is linear regression: it
trains in seconds, its coefficients are inspectable, and it captures almost all
of the available signal.

That the gap is so small is itself the finding: daily maximum temperature in
Egypt is close to linearly predictable from yesterday's maximum plus the
seasonal cycle. There is little non-linear structure left for an ensemble to
exploit."""),
    ("md", "## 4.3 What the model actually uses"),
    ("code", """display(Image(filename=str(ROOT / "results/figures/phase4_feature_importance.png")))
pd.read_csv(ROOT / "results/tables/phase4_feature_importance.csv")"""),
    ("md", """Yesterday's maximum carries **83 %** of the importance. Latitude, the same
day's minimum and the two cyclical day-of-year terms share most of the rest.
The `year` feature contributes 0.4 % — the warming trend is real but it is
about 0.01 °C per year, two orders of magnitude smaller than day-to-day
variation, so it is nearly invisible to a next-day forecaster even though it
dominates the 30-year comparison in Phase 2."""),
    ("code", """display(Image(filename=str(ROOT / "results/figures/phase4_prediction_diagnostics.png")))"""),
    ("md", """The residuals are centred near zero and roughly symmetric, so the model is
not systematically biased. The spread is widest at the hot end: the largest
errors are on the hottest days, which is precisely when an operational forecast
matters most for grid load. A model aimed at extreme-heat warning would need to
be trained with an asymmetric loss, or as a classifier on the ≥ 40 °C event
directly."""),
    ("md", """## 4.4 Unsupervised: do the data know Egypt's climate zones?

K-Means over each station's 12-month temperature climatology, with k chosen by
silhouette score."""),
    ("code", """pd.read_csv(ROOT / "results/tables/phase4_kmeans_silhouette.csv")"""),
    ("code", """display(Image(filename=str(ROOT / "results/figures/phase4_station_clusters.png")))
pd.read_csv(ROOT / "results/tables/phase4_station_clusters.csv")[
    ["station_name", "governorate", "climate_region", "cluster"]]"""),
    ("md", """**k = 3** scores highest (silhouette 0.752), and the clusters it finds were
never shown the governorate or region labels:

* **Cluster 0 — the hot south:** Aswan, Kharga, Dakhla, South Valley
  (Qena), and Shalatin. Peak monthly means above 40 °C.
* **Cluster 1 — the Mediterranean rim:** Alexandria, Port Said, Mersa
  Matruh, Salloum, Sallum Plateau, El Arish. Maritime-moderated, peak near
  30 °C.
* **Cluster 2 — everything in between:** Greater Cairo, the Suez Canal
  cities, Minya, Siwa, Bahariya, Hurghada.

The algorithm recovers the standard geographic division of Egypt from
temperature alone. Two assignments are worth noting: **Hurghada** sits with
middle Egypt rather than with Shalatin despite both being Red Sea coast — the
sea moderates it, and 500 km of latitude separate them. **Siwa** clusters with
middle Egypt rather than with the other oases, because at 29 °N it is six
degrees of latitude north of Kharga and Dakhla. Both cases show the clustering
tracking real climate rather than the administrative labels, which is the point
of running it unsupervised."""),
]

NOTEBOOKS = {
    "01_phase1_problem_and_data.ipynb": NOTEBOOK_01,
    "02_phase2_cleaning_and_eda.ipynb": NOTEBOOK_02,
    "03_phase3_mapreduce_vs_spark.ipynb": NOTEBOOK_03,
    "04_phase4_mllib.ipynb": NOTEBOOK_04,
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", action="store_true", help="build without executing")
    parser.add_argument("--only", help="execute only this notebook filename")
    args = parser.parse_args()

    NB_DIR.mkdir(parents=True, exist_ok=True)
    for filename, cells in NOTEBOOKS.items():
        path = NB_DIR / filename
        nbf.write(nb(cells), path)
        print(f"[built] {path.name} ({len(cells)} cells)")

    if args.build:
        return 0

    from nbclient import NotebookClient

    for filename in NOTEBOOKS:
        if args.only and args.only != filename:
            continue
        path = NB_DIR / filename
        print(f"\n[executing] {filename} ...", flush=True)
        notebook = nbf.read(path, as_version=4)
        client = NotebookClient(notebook, timeout=3600, kernel_name="python3",
                                resources={"metadata": {"path": str(NB_DIR)}})
        client.execute()
        nbf.write(notebook, path)
        outputs = sum(len(c.get("outputs", [])) for c in notebook.cells)
        print(f"[done] {filename}: {outputs} cell outputs preserved")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
