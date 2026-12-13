#!/usr/bin/env python3
"""
Export the cleaned station-day table as the flat, headerless CSV that the
Hadoop Streaming job consumes (and that every other implementation in the
Phase 3 benchmark reads, so all four run on byte-identical input).

Columns: station_id,governorate,obs_date,tmax_c

Also writes three sampled inputs (10 %, 25 %, 50 %) used for the scalability
test.  Sampling is deterministic (`seed=42`) so the benchmark is reproducible.

Usage:
    python src/phase3_comparison/export_mr_input.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F                     # noqa: E402

from common.spark_utils import build_spark, project_path   # noqa: E402

FRACTIONS = {"10pct": 0.10, "25pct": 0.25, "50pct": 0.50}


def main() -> int:
    spark = build_spark("BDA-Phase3-ExportInput")
    out_dir = project_path("data", "clean")
    out_dir.mkdir(parents=True, exist_ok=True)

    sdf = (
        spark.read.parquet(str(out_dir / "station_day.parquet"))
        .filter(F.col("tmax_c").isNotNull())
        .select(
            "station_id",
            "governorate",
            F.date_format("obs_date", "yyyy-MM-dd").alias("obs_date"),
            F.col("tmax_c").cast("double").alias("tmax_c"),
        )
        .orderBy("station_id", "obs_date")
    )

    pdf = sdf.toPandas()
    full = out_dir / "mr_input_full.csv"
    pdf.to_csv(full, index=False, header=False)
    print(f"[ok] {full.name}: {len(pdf):,} rows, {full.stat().st_size:,} bytes")

    for label, frac in FRACTIONS.items():
        sample = pdf.sample(frac=frac, random_state=42).sort_values(
            ["station_id", "obs_date"]
        )
        path = out_dir / f"mr_input_{label}.csv"
        sample.to_csv(path, index=False, header=False)
        print(f"[ok] {path.name}: {len(sample):,} rows, {path.stat().st_size:,} bytes")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
