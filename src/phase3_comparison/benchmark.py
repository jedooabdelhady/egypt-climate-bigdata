#!/usr/bin/env python3
"""
Phase 3 - Distributed processing and performance evaluation.

One analytical task, four implementations:

    For every (governorate, year-month): number of observed days, mean daily
    maximum temperature, and highest daily maximum temperature.

    1. pandas                (single-machine, in-memory)
    2. Hadoop MapReduce      (Hadoop Streaming: mapper -> combiner -> reducer)
    3. PySpark RDD           (map / reduceByKey)
    4. PySpark DataFrame     (groupBy / agg, Catalyst-optimised)

Every implementation reads the same headerless CSV, so correctness can be
compared key-by-key.  Each is timed on four input sizes (10 %, 25 %, 50 %,
100 %) to examine scalability.

Spark's JVM start-up cost is measured once and reported separately, so the
per-run timings compare the actual distributed computation rather than process
start-up.

Usage:
    python src/phase3_comparison/benchmark.py [--repeats 3]
"""
from __future__ import annotations

import argparse
import math
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib                                              # noqa: E402
matplotlib.use("Agg")
import matplotlib.pyplot as plt                                # noqa: E402
import pandas as pd                                            # noqa: E402

from common.spark_utils import build_spark, project_path       # noqa: E402

SRC = Path(__file__).resolve().parent
COLUMNS = ["station_id", "governorate", "obs_date", "tmax_c"]
INPUTS = [
    ("10%",  "mr_input_10pct.csv"),
    ("25%",  "mr_input_25pct.csv"),
    ("50%",  "mr_input_50pct.csv"),
    ("100%", "mr_input_full.csv"),
]
PALETTE = {"pandas": "#E69F00", "Hadoop MapReduce": "#D55E00",
           "PySpark RDD": "#0072B2", "PySpark DataFrame": "#009E73"}


# --------------------------------------------------------------------------- #
# The four implementations.  Each returns {(governorate, year_month): (n, mean, max)}
# --------------------------------------------------------------------------- #
def run_pandas(path: Path) -> dict:
    df = pd.read_csv(path, names=COLUMNS, header=None)
    df["year_month"] = df["obs_date"].str.slice(0, 7)
    grouped = df.groupby(["governorate", "year_month"])["tmax_c"].agg(
        ["count", "mean", "max"]
    )
    return {k: (int(r["count"]), float(r["mean"]), float(r["max"]))
            for k, r in grouped.iterrows()}


def run_mapreduce(path: Path) -> dict:
    """Hadoop Streaming contract reproduced with pipes: map | sort | combine | sort | reduce."""
    python = sys.executable
    stages = [
        [python, str(SRC / "mapper.py")],
        None,                                     # shuffle/sort
        [python, str(SRC / "combiner.py")],
        None,                                     # sort
        [python, str(SRC / "reducer.py")],
    ]
    data = path.read_bytes()
    for stage in stages:
        if stage is None:
            lines = data.decode().splitlines()
            lines.sort()
            data = ("\n".join(lines) + "\n").encode()
            continue
        proc = subprocess.run(stage, input=data, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, check=True)
        data = proc.stdout

    out = {}
    for line in data.decode().splitlines():
        if not line:
            continue
        gov, year_month, n, mean, mx = line.split("\t")
        out[(gov, year_month)] = (int(n), float(mean), float(mx))
    return out


def run_spark_rdd(spark, path: Path) -> dict:
    def parse(line):
        parts = line.split(",")
        if len(parts) < 4 or not parts[3]:
            return None
        try:
            value = float(parts[3])
        except ValueError:
            return None
        return ((parts[1], parts[2][:7]), (value, 1, value))

    rdd = (
        spark.sparkContext.textFile(str(path))
        .map(parse)
        .filter(lambda x: x is not None)
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], max(a[2], b[2])))
    )
    return {k: (c, s / c, m) for k, (s, c, m) in rdd.collect()}


def run_spark_dataframe(spark, path: Path) -> dict:
    from pyspark.sql import functions as F

    sdf = (
        spark.read.csv(str(path), header=False, inferSchema=False)
        .toDF(*COLUMNS)
        .select(
            "governorate",
            F.substring("obs_date", 1, 7).alias("year_month"),
            F.col("tmax_c").cast("double").alias("tmax_c"),
        )
        .filter(F.col("tmax_c").isNotNull())
        .groupBy("governorate", "year_month")
        .agg(F.count("*").alias("n"),
             F.avg("tmax_c").alias("mean_tmax"),
             F.max("tmax_c").alias("max_tmax"))
    )
    return {(r["governorate"], r["year_month"]): (r["n"], r["mean_tmax"], r["max_tmax"])
            for r in sdf.collect()}


# --------------------------------------------------------------------------- #
def results_match(a: dict, b: dict, tol: float = 1e-6) -> tuple[bool, str]:
    if set(a) != set(b):
        only_a, only_b = len(set(a) - set(b)), len(set(b) - set(a))
        return False, f"key sets differ (+{only_a}/-{only_b})"
    for key, (n1, m1, x1) in a.items():
        n2, m2, x2 = b[key]
        if n1 != n2 or not math.isclose(m1, m2, abs_tol=1e-4) \
           or not math.isclose(x1, x2, abs_tol=tol):
            return False, f"value mismatch at {key}: {a[key]} vs {b[key]}"
    return True, "identical"


def timed(fn, repeats: int) -> tuple[dict, list[float]]:
    times, result = [], None
    for _ in range(repeats):
        start = time.perf_counter()
        result = fn()
        times.append(time.perf_counter() - start)
    return result, times


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()

    clean_dir = project_path("data", "clean")
    tables = project_path("results", "tables")
    figures = project_path("results", "figures")
    tables.mkdir(parents=True, exist_ok=True)
    figures.mkdir(parents=True, exist_ok=True)

    # --- Spark start-up cost, measured once and reported separately ---------
    jvm_start = time.perf_counter()
    spark = build_spark("BDA-Phase3-Benchmark")
    spark.sparkContext.parallelize([1]).count()        # force JVM + executors up
    jvm_seconds = time.perf_counter() - jvm_start
    print(f"Spark {spark.version} | session start-up: {jvm_seconds:.2f} s "
          f"(excluded from the per-run timings below)\n")

    rows, correctness = [], []
    for label, filename in INPUTS:
        path = clean_dir / filename
        n_rows = sum(1 for _ in path.open())
        size_mb = path.stat().st_size / 1_048_576
        print(f"--- input {label}: {n_rows:,} rows, {size_mb:.1f} MiB ---")

        implementations = {
            "pandas":            lambda p=path: run_pandas(p),
            "Hadoop MapReduce":  lambda p=path: run_mapreduce(p),
            "PySpark RDD":       lambda p=path: run_spark_rdd(spark, p),
            "PySpark DataFrame": lambda p=path: run_spark_dataframe(spark, p),
        }

        baseline = None
        for name, fn in implementations.items():
            result, times = timed(fn, args.repeats)
            median = statistics.median(times)
            if baseline is None:
                baseline, baseline_name = result, name
                verdict = "reference"
            else:
                ok, detail = results_match(baseline, result)
                verdict = "match" if ok else f"MISMATCH: {detail}"
            correctness.append({"input": label, "implementation": name,
                                "output_keys": len(result), "vs_pandas": verdict})
            rows.append({
                "input": label, "rows": n_rows, "size_mb": round(size_mb, 2),
                "implementation": name,
                "median_seconds": round(median, 4),
                "min_seconds": round(min(times), 4),
                "max_seconds": round(max(times), 4),
                "rows_per_second": int(n_rows / median),
                "output_keys": len(result),
            })
            print(f"  {name:<19} {median:7.3f} s   "
                  f"({n_rows / median:>10,.0f} rows/s)   keys={len(result)}   {verdict}")
        print()

    timing = pd.DataFrame(rows)
    timing.to_csv(tables / "phase3_timing.csv", index=False)
    pd.DataFrame(correctness).to_csv(tables / "phase3_correctness.csv", index=False)

    # Speed-up relative to pandas on the same input
    pivot = timing.pivot(index="input", columns="implementation", values="median_seconds")
    pivot = pivot.reindex([lbl for lbl, _ in INPUTS])
    speedup = pivot.div(pivot["pandas"], axis=0).round(2)
    speedup.to_csv(tables / "phase3_relative_to_pandas.csv")
    print("Median seconds per implementation:\n", pivot.round(3).to_string(), "\n")
    print("Runtime relative to pandas (lower is faster):\n", speedup.to_string(), "\n")

    env = pd.DataFrame([{
        "python": platform.python_version(),
        "spark": spark.version,
        "java": "17 (OpenJDK)",
        "platform": f"{platform.system()} {platform.release()}",
        "processor": platform.processor(),
        "spark_master": spark.sparkContext.master,
        "spark_startup_seconds": round(jvm_seconds, 2),
        "repeats_per_measurement": args.repeats,
    }])
    env.to_csv(tables / "phase3_environment.csv", index=False)

    # --- charts -------------------------------------------------------------
    plt.rcParams.update({"figure.dpi": 150, "savefig.dpi": 150,
                         "savefig.bbox": "tight", "font.size": 9,
                         "axes.grid": True, "grid.alpha": 0.25,
                         "axes.spines.top": False, "axes.spines.right": False,
                         "axes.titlesize": 11, "axes.titleweight": "bold"})

    fig, ax = plt.subplots(figsize=(8, 4.2))
    labels = [lbl for lbl, _ in INPUTS]
    width = 0.8 / len(PALETTE)
    for i, impl in enumerate(PALETTE):
        vals = [pivot.loc[lbl, impl] for lbl in labels]
        ax.bar([x + i * width for x in range(len(labels))], vals,
               width=width, label=impl, color=PALETTE[impl])
    ax.set_xticks([x + 0.4 - width / 2 for x in range(len(labels))])
    ax.set_xticklabels([f"{lbl}\n({timing[timing['input'] == lbl]['rows'].iloc[0]:,} rows)"
                        for lbl in labels])
    ax.set_ylabel("Median runtime (seconds)")
    ax.set_title("Phase 3 - Runtime of the same aggregation, four implementations\n"
                 "(Spark session start-up excluded)")
    ax.legend(frameon=False, fontsize=8)
    fig.savefig(figures / "phase3_runtime_comparison.png")
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(7.4, 4.2))
    for impl in PALETTE:
        sub = timing[timing["implementation"] == impl].sort_values("rows")
        ax.plot(sub["rows"], sub["median_seconds"], marker="o",
                label=impl, color=PALETTE[impl], lw=1.8)
    ax.set_xlabel("Input rows")
    ax.set_ylabel("Median runtime (seconds)")
    ax.set_title("Phase 3 - Scalability: runtime against input size")
    ax.legend(frameon=False, fontsize=8)
    fig.savefig(figures / "phase3_scalability.png")
    plt.close(fig)

    print(f"[fig] {figures / 'phase3_runtime_comparison.png'}")
    print(f"[fig] {figures / 'phase3_scalability.png'}")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
