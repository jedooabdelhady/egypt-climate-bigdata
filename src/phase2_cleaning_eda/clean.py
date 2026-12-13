#!/usr/bin/env python3
"""
Phase 2 (part 1) - Distributed data cleaning and preprocessing with PySpark.

Reads the 23 raw GHCN-Daily station files, reshapes them into one tidy
"one row = one observation" table, applies the documented cleaning rules, then
pivots back into an analysis-ready station-day table with engineered features.

Outputs
-------
data/clean/observations_long.parquet   tidy long table (one row per observation)
data/clean/station_day.parquet         station-day table with engineered features
results/tables/phase2_cleaning_log.csv row counts after every cleaning stage
results/tables/phase2_missingness.csv  completeness per station

Usage:
    python src/phase2_cleaning_eda/clean.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, functions as F, types as T  # noqa: E402

from common.spark_utils import build_spark, project_path, write_parquet  # noqa: E402
from common.stations import STATION_IDS  # noqa: E402

# GHCN-Daily element -> (scale factor to SI unit, clean column name, unit label)
ELEMENTS = {
    "TMAX": (0.1, "tmax_c", "degC"),
    "TMIN": (0.1, "tmin_c", "degC"),
    "TAVG": (0.1, "tavg_c", "degC"),
    "PRCP": (0.1, "prcp_mm", "mm"),
}

# Physically plausible ranges for Egypt (used to reject invalid records).
VALID_RANGE = {
    "TMAX": (-10.0, 58.0),
    "TMIN": (-15.0, 45.0),
    "TAVG": (-12.0, 50.0),
    "PRCP": (0.0, 400.0),
}

RAW_COLUMNS = [
    "STATION", "DATE", "LATITUDE", "LONGITUDE", "ELEVATION", "NAME",
]


def load_raw(spark, raw_dir: Path) -> DataFrame:
    """
    Load every station CSV into one DataFrame.

    NOAA emits a different column set per station (a station with no TAVG has
    no TAVG column at all), so each file is read separately and the missing
    element columns are filled with nulls before the union.
    """
    frames = []
    for station_id in STATION_IDS:
        path = raw_dir / f"{station_id}.csv"
        if not path.exists():
            raise FileNotFoundError(
                f"{path} missing - run src/phase1_acquisition/download_noaa.py first"
            )
        sdf = (
            spark.read.option("header", True)
            .option("quote", '"')
            .option("escape", '"')
            .csv(str(path))
        )
        for col in RAW_COLUMNS:
            if col not in sdf.columns:
                sdf = sdf.withColumn(col, F.lit(None).cast("string"))
        for element in ELEMENTS:
            if element not in sdf.columns:
                sdf = sdf.withColumn(element, F.lit(None).cast("string"))
            if f"{element}_ATTRIBUTES" not in sdf.columns:
                sdf = sdf.withColumn(f"{element}_ATTRIBUTES", F.lit(None).cast("string"))
        select_cols = RAW_COLUMNS + [
            c for e in ELEMENTS for c in (e, f"{e}_ATTRIBUTES")
        ]
        frames.append(sdf.select(*select_cols))

    union = frames[0]
    for frame in frames[1:]:
        union = union.unionByName(frame)
    return union


def to_long(raw: DataFrame) -> DataFrame:
    """Reshape the wide station-day table into one row per observation."""
    stack_expr = ", ".join(
        f"'{e}', CAST({e} AS STRING), CAST({e}_ATTRIBUTES AS STRING)" for e in ELEMENTS
    )
    return (
        raw.select(
            F.col("STATION").alias("station_id"),
            F.to_date("DATE").alias("obs_date"),
            F.col("LATITUDE").cast("double").alias("latitude"),
            F.col("LONGITUDE").cast("double").alias("longitude"),
            F.col("ELEVATION").cast("double").alias("elevation_m"),
            F.expr(
                f"stack({len(ELEMENTS)}, {stack_expr}) as (element, raw_value, attributes)"
            ),
        )
    )


def clean_long(long_df: DataFrame, log: list[tuple[str, int]]) -> DataFrame:
    """Apply the cleaning rules, recording the surviving row count at each stage."""

    def record(stage: str, sdf: DataFrame) -> DataFrame:
        sdf = sdf.cache()
        log.append((stage, sdf.count()))
        return sdf

    df = record("00_raw_observation_slots", long_df)

    # --- 1. missing values -------------------------------------------------
    df = df.withColumn("raw_value", F.trim("raw_value"))
    df = record(
        "01_drop_missing_values",
        df.filter(F.col("raw_value").isNotNull() & (F.col("raw_value") != "")),
    )

    # --- 2. NOAA quality flags --------------------------------------------
    # ATTRIBUTES is "mflag,qflag,sflag"; a non-blank qflag means the value
    # failed one of NOAA's quality-assurance checks.
    df = df.withColumn("qflag", F.split(F.coalesce("attributes", F.lit(",,")), ",").getItem(1))
    df = record(
        "02_drop_failed_quality_flag",
        df.filter(F.col("qflag").isNull() | (F.trim("qflag") == "")),
    )

    # --- 3. unit conversion (tenths -> SI) ---------------------------------
    scale = F.create_map(*[x for e, (s, _, _) in ELEMENTS.items() for x in (F.lit(e), F.lit(s))])
    df = df.withColumn("value", F.col("raw_value").cast("double") * scale[F.col("element")])
    df = record("03_unit_conversion", df.filter(F.col("value").isNotNull()))

    # --- 4. duplicates ------------------------------------------------------
    df = record(
        "04_drop_duplicates",
        df.dropDuplicates(["station_id", "obs_date", "element"]),
    )

    # --- 5. invalid / out-of-range records ---------------------------------
    range_ok = F.lit(False)
    for element, (lo, hi) in VALID_RANGE.items():
        range_ok = range_ok | (
            (F.col("element") == element) & F.col("value").between(lo, hi)
        )
    df = record("05_drop_out_of_range", df.filter(range_ok))

    # --- 6. statistical outliers (per station / element / month) -----------
    # Tukey fences on the inter-quartile range, computed within each
    # station-element-month group so that seasonal variation is respected.
    month_df = df.withColumn("month", F.month("obs_date"))
    quartiles = month_df.groupBy("station_id", "element", "month").agg(
        F.expr("percentile_approx(value, 0.25, 1000)").alias("q1"),
        F.expr("percentile_approx(value, 0.75, 1000)").alias("q3"),
    )
    flagged = (
        month_df.join(quartiles, ["station_id", "element", "month"], "left")
        .withColumn("iqr", F.col("q3") - F.col("q1"))
        .withColumn(
            "is_outlier",
            (F.col("iqr") > 0)
            & (
                (F.col("value") < F.col("q1") - 3.0 * F.col("iqr"))
                | (F.col("value") > F.col("q3") + 3.0 * F.col("iqr"))
            ),
        )
    )
    df = record("06_drop_iqr_outliers", flagged.filter(~F.col("is_outlier")))

    return df.select(
        "station_id", "obs_date", "element", "value",
        "latitude", "longitude", "elevation_m",
    )


def pivot_station_day(long_df: DataFrame, stations: DataFrame) -> DataFrame:
    """Pivot the tidy table back to one row per station-day and engineer features."""
    wide = (
        long_df.groupBy("station_id", "obs_date", "latitude", "longitude", "elevation_m")
        .pivot("element", list(ELEMENTS))
        .agg(F.first("value"))
    )
    for element, (_, clean_name, _) in ELEMENTS.items():
        wide = wide.withColumnRenamed(element, clean_name)

    wide = (
        wide
        # --- inconsistency: a day cannot have TMAX below TMIN ---------------
        .withColumn(
            "consistent",
            F.col("tmax_c").isNull() | F.col("tmin_c").isNull()
            | (F.col("tmax_c") >= F.col("tmin_c")),
        )
        .filter(F.col("consistent"))
        .drop("consistent")
        # --- feature engineering -------------------------------------------
        .withColumn("year", F.year("obs_date"))
        .withColumn("month", F.month("obs_date"))
        .withColumn("day_of_year", F.dayofyear("obs_date"))
        .withColumn("decade", (F.col("year") / 10).cast("int") * 10)
        .withColumn(
            "season",
            F.when(F.col("month").isin(12, 1, 2), "Winter")
            .when(F.col("month").isin(3, 4, 5), "Spring")
            .when(F.col("month").isin(6, 7, 8), "Summer")
            .otherwise("Autumn"),
        )
        .withColumn("temp_range_c", F.col("tmax_c") - F.col("tmin_c"))
        .withColumn(
            "tavg_filled_c",
            F.coalesce("tavg_c", (F.col("tmax_c") + F.col("tmin_c")) / 2.0),
        )
        .withColumn(
            "tavg_source",
            F.when(F.col("tavg_c").isNotNull(), "measured")
            .when(F.col("tavg_filled_c").isNotNull(), "midpoint_imputed")
            .otherwise("unavailable"),
        )
        .withColumn("is_hot_day", (F.col("tmax_c") >= 40.0).cast("int"))
        .withColumn("is_rain_day", (F.coalesce("prcp_mm", F.lit(0.0)) >= 1.0).cast("int"))
    )
    # --- join the station dimension table (governorate / climate region) ----
    return wide.join(F.broadcast(stations), "station_id", "left")


def main() -> int:
    spark = build_spark("BDA-Phase2-Cleaning")
    print(f"Spark {spark.version} | master={spark.sparkContext.master}")

    raw_dir = project_path("data", "raw")
    stations = (
        spark.read.option("header", True)
        .csv(str(project_path("data", "stations_egypt.csv")))
    )

    log: list[tuple[str, int]] = []
    raw = load_raw(spark, raw_dir)
    station_days = raw.count()
    print(f"raw station-day rows: {station_days:,}")

    long_clean = clean_long(to_long(raw), log)
    station_day = pivot_station_day(long_clean, stations)

    clean_dir = project_path("data", "clean")
    write_parquet(long_clean, clean_dir / "observations_long.parquet")
    write_parquet(station_day, clean_dir / "station_day.parquet")

    log.append(("07_station_day_rows_after_consistency", station_day.count()))

    # --- cleaning log -------------------------------------------------------
    tables = project_path("results", "tables")
    tables.mkdir(parents=True, exist_ok=True)
    log_schema = T.StructType([
        T.StructField("stage", T.StringType()),
        T.StructField("rows", T.LongType()),
    ])
    log_df = spark.createDataFrame(log, schema=log_schema)
    start = log[0][1]
    log_df = log_df.withColumn(
        "pct_of_raw_slots", F.round(100.0 * F.col("rows") / F.lit(start), 2)
    )
    log_df.toPandas().to_csv(tables / "phase2_cleaning_log.csv", index=False)
    log_df.show(truncate=False)

    # --- completeness per station ------------------------------------------
    missingness = (
        station_day.groupBy("station_id", "station_name", "governorate")
        .agg(
            F.count("*").alias("station_days"),
            F.min("obs_date").alias("first_date"),
            F.max("obs_date").alias("last_date"),
            F.round(100.0 * F.avg(F.col("tmax_c").isNotNull().cast("int")), 1).alias("pct_tmax"),
            F.round(100.0 * F.avg(F.col("tmin_c").isNotNull().cast("int")), 1).alias("pct_tmin"),
            F.round(100.0 * F.avg(F.col("tavg_c").isNotNull().cast("int")), 1).alias("pct_tavg"),
            F.round(100.0 * F.avg(F.col("prcp_mm").isNotNull().cast("int")), 1).alias("pct_prcp"),
        )
        .orderBy("station_id")
    )
    missingness.toPandas().to_csv(tables / "phase2_missingness.csv", index=False)
    missingness.show(25, truncate=False)

    print(f"\nclean observations (long): {long_clean.count():,}")
    print(f"clean station-day rows   : {station_day.count():,}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
