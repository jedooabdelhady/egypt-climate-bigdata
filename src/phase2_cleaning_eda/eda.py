#!/usr/bin/env python3
"""
Phase 2 (part 2) - Exploratory data analysis with PySpark DataFrames + Spark SQL.

Answers the five analytical questions defined in Phase 1, writing every result
table to results/tables/ and every figure to results/figures/.

Usage:
    python src/phase2_cleaning_eda/eda.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib                                              # noqa: E402
matplotlib.use("Agg")
import matplotlib.pyplot as plt                                # noqa: E402
import pandas as pd                                            # noqa: E402
from pyspark.sql import functions as F                         # noqa: E402

from common.spark_utils import build_spark, project_path       # noqa: E402

FIG = project_path("results", "figures")
TAB = project_path("results", "tables")

# A colour-blind-safe qualitative palette (Okabe-Ito), used for every chart.
PALETTE = ["#0072B2", "#D55E00", "#009E73", "#CC79A7",
           "#E69F00", "#56B4E9", "#8C564B", "#333333"]

plt.rcParams.update({
    "figure.dpi": 150,
    "savefig.dpi": 150,
    "savefig.bbox": "tight",
    "font.size": 9,
    "axes.grid": True,
    "grid.alpha": 0.25,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.titlesize": 11,
    "axes.titleweight": "bold",
})


def save(fig, name: str) -> None:
    FIG.mkdir(parents=True, exist_ok=True)
    path = FIG / name
    fig.savefig(path)
    plt.close(fig)
    print(f"  [fig] {path.relative_to(project_path())}")


def dump(pdf: pd.DataFrame, name: str) -> None:
    TAB.mkdir(parents=True, exist_ok=True)
    path = TAB / name
    pdf.to_csv(path, index=False)
    print(f"  [tab] {path.relative_to(project_path())}  ({len(pdf)} rows)")


def main() -> int:
    spark = build_spark("BDA-Phase2-EDA")
    print(f"Spark {spark.version}\n")

    station_day = spark.read.parquet(
        str(project_path("data", "clean", "station_day.parquet"))
    )
    station_day.createOrReplaceTempView("station_day")

    stations = spark.read.option("header", True).csv(
        str(project_path("data", "stations_egypt.csv"))
    )
    stations.createOrReplaceTempView("stations")

    print(f"station-day rows: {station_day.count():,}")
    print(f"date range      : "
          f"{station_day.agg(F.min('obs_date')).first()[0]} -> "
          f"{station_day.agg(F.max('obs_date')).first()[0]}\n")

    # ------------------------------------------------------------------ #
    # Descriptive statistics (Spark DataFrame API)                        #
    # ------------------------------------------------------------------ #
    desc = (
        station_day.select("tmax_c", "tmin_c", "tavg_filled_c", "temp_range_c", "prcp_mm")
        .summary("count", "mean", "stddev", "min", "25%", "50%", "75%", "max")
        .toPandas()
    )
    dump(desc, "phase2_descriptive_stats.csv")
    print(desc.to_string(index=False), "\n")

    # ------------------------------------------------------------------ #
    # Q1 - long-term warming trend per climate region (Spark SQL)         #
    # ------------------------------------------------------------------ #
    q1 = spark.sql("""
        SELECT   year,
                 climate_region,
                 ROUND(AVG(tmax_c), 2)        AS mean_tmax_c,
                 ROUND(AVG(tavg_filled_c), 2) AS mean_tavg_c,
                 COUNT(*)                     AS station_days
        FROM     station_day
        WHERE    year BETWEEN 1920 AND 2025
          AND    tmax_c IS NOT NULL
        GROUP BY year, climate_region
        HAVING   COUNT(*) >= 180
        ORDER BY year, climate_region
    """)
    q1_pdf = q1.toPandas()
    dump(q1_pdf, "q1_annual_mean_by_region.csv")

    national = spark.sql("""
        SELECT   year,
                 ROUND(AVG(tmax_c), 3) AS mean_tmax_c,
                 ROUND(AVG(tmin_c), 3) AS mean_tmin_c,
                 COUNT(DISTINCT station_id) AS n_stations
        FROM     station_day
        WHERE    year BETWEEN 1920 AND 2025 AND tmax_c IS NOT NULL
        GROUP BY year
        HAVING   COUNT(DISTINCT station_id) >= 3
        ORDER BY year
    """).toPandas()
    dump(national, "q1_national_annual_trend.csv")

    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(national["year"], national["mean_tmax_c"], color=PALETTE[1],
            lw=1.1, label="Mean daily maximum")
    ax.plot(national["year"], national["mean_tmin_c"], color=PALETTE[0],
            lw=1.1, label="Mean daily minimum")
    for col, colour in (("mean_tmax_c", PALETTE[1]), ("mean_tmin_c", PALETTE[0])):
        roll = national[col].rolling(10, center=True, min_periods=5).mean()
        ax.plot(national["year"], roll, color=colour, lw=2.6, alpha=0.85)
    ax.set_title("Q1 - Egypt annual mean daily temperature, 1920-2025\n"
                 "(thin = yearly, thick = 10-year rolling mean)")
    ax.set_xlabel("Year")
    ax.set_ylabel("Temperature (°C)")
    ax.legend(frameon=False)
    save(fig, "q1_national_temperature_trend.png")

    fig, ax = plt.subplots(figsize=(8, 4.2))
    for i, (region, grp) in enumerate(q1_pdf.groupby("climate_region")):
        grp = grp.sort_values("year")
        ax.plot(grp["year"], grp["mean_tmax_c"].rolling(8, min_periods=3).mean(),
                label=region, color=PALETTE[i % len(PALETTE)], lw=1.8)
    ax.set_title("Q1 - Mean daily maximum temperature by climate region\n"
                 "(8-year rolling mean)")
    ax.set_xlabel("Year")
    ax.set_ylabel("Mean TMAX (°C)")
    ax.legend(frameon=False, fontsize=7, ncol=2)
    save(fig, "q1_region_temperature_trend.png")

    # ------------------------------------------------------------------ #
    # Q2 - monthly climatology per governorate (join + pivot)             #
    # ------------------------------------------------------------------ #
    q2 = (
        station_day.filter(F.col("tmax_c").isNotNull())
        .groupBy("governorate", "month")
        .agg(F.round(F.avg("tmax_c"), 2).alias("mean_tmax_c"),
             F.count("*").alias("n"))
        .filter(F.col("n") >= 60)
    )
    q2_pdf = q2.toPandas()
    dump(q2_pdf, "q2_monthly_climatology_by_governorate.csv")

    pivot = (q2_pdf.pivot(index="governorate", columns="month", values="mean_tmax_c")
             .sort_values(by=7, ascending=False))
    fig, ax = plt.subplots(figsize=(8, 4.6))
    im = ax.imshow(pivot.values, aspect="auto", cmap="YlOrRd")
    ax.set_xticks(range(12))
    ax.set_xticklabels(["Jan", "Feb", "Mar", "Apr", "May", "Jun",
                        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"])
    ax.set_yticks(range(len(pivot)))
    ax.set_yticklabels(pivot.index)
    ax.grid(False)
    for r in range(pivot.shape[0]):
        for c in range(pivot.shape[1]):
            v = pivot.values[r, c]
            if pd.notna(v):
                ax.text(c, r, f"{v:.0f}", ha="center", va="center", fontsize=6.5,
                        color="black" if v < 35 else "white")
    fig.colorbar(im, ax=ax, label="Mean TMAX (°C)")
    ax.set_title("Q2 - Monthly mean daily maximum temperature by governorate")
    save(fig, "q2_monthly_climatology_heatmap.png")

    # ------------------------------------------------------------------ #
    # Q3 - extreme heat days (TMAX >= 40 °C) per decade and region        #
    # ------------------------------------------------------------------ #
    q3 = spark.sql("""
        SELECT   decade,
                 climate_region,
                 SUM(is_hot_day)                                   AS hot_days,
                 COUNT(*)                                          AS observed_days,
                 ROUND(100.0 * SUM(is_hot_day) / COUNT(*), 2)      AS pct_hot_days
        FROM     station_day
        WHERE    tmax_c IS NOT NULL AND decade BETWEEN 1920 AND 2020
        GROUP BY decade, climate_region
        HAVING   COUNT(*) >= 365
        ORDER BY decade, climate_region
    """).toPandas()
    dump(q3, "q3_hot_days_by_decade_region.csv")

    q3_nat = spark.sql("""
        SELECT   decade,
                 ROUND(100.0 * SUM(is_hot_day) / COUNT(*), 2) AS pct_hot_days,
                 COUNT(*) AS observed_days
        FROM     station_day
        WHERE    tmax_c IS NOT NULL AND decade BETWEEN 1920 AND 2020
        GROUP BY decade ORDER BY decade
    """).toPandas()
    dump(q3_nat, "q3_hot_days_national.csv")

    fig, ax = plt.subplots(figsize=(7.6, 4))
    ax.bar(q3_nat["decade"].astype(str), q3_nat["pct_hot_days"],
           color=PALETTE[1], width=0.62)
    for x, y in zip(range(len(q3_nat)), q3_nat["pct_hot_days"]):
        ax.text(x, y + 0.12, f"{y:.1f}%", ha="center", fontsize=7.5)
    ax.set_title("Q3 - Share of observed days reaching 40 °C or above, by decade")
    ax.set_xlabel("Decade")
    ax.set_ylabel("% of observed station-days")
    save(fig, "q3_hot_days_by_decade.png")

    # ------------------------------------------------------------------ #
    # Q4 - diurnal temperature range by region and season                 #
    # ------------------------------------------------------------------ #
    q4 = (
        station_day.filter(F.col("temp_range_c").isNotNull())
        .groupBy("climate_region", "season")
        .agg(F.round(F.avg("temp_range_c"), 2).alias("mean_range_c"),
             F.count("*").alias("n"))
        .filter(F.col("n") >= 200)
        .orderBy("climate_region", "season")
    ).toPandas()
    dump(q4, "q4_diurnal_range_by_region_season.csv")

    order = ["Winter", "Spring", "Summer", "Autumn"]
    regions = sorted(q4["climate_region"].unique())
    fig, ax = plt.subplots(figsize=(8.4, 4.2))
    width = 0.8 / len(order)
    for i, season in enumerate(order):
        sub = q4[q4["season"] == season].set_index("climate_region").reindex(regions)
        ax.bar([x + i * width for x in range(len(regions))], sub["mean_range_c"],
               width=width, label=season, color=PALETTE[i])
    ax.set_xticks([x + 0.4 - width / 2 for x in range(len(regions))])
    ax.set_xticklabels(regions, rotation=22, ha="right", fontsize=7.5)
    ax.set_ylabel("Mean TMAX − TMIN (°C)")
    ax.set_title("Q4 - Diurnal temperature range by climate region and season")
    ax.legend(frameon=False, ncol=4, fontsize=8)
    save(fig, "q4_diurnal_range.png")

    # ------------------------------------------------------------------ #
    # Q5 - rainfall distribution                                          #
    # ------------------------------------------------------------------ #
    q5 = spark.sql("""
        SELECT   s.governorate,
                 ROUND(SUM(d.prcp_mm) / COUNT(DISTINCT d.year), 1) AS mean_annual_prcp_mm,
                 ROUND(100.0 * SUM(d.is_rain_day) / COUNT(*), 2)   AS pct_rain_days,
                 COUNT(*)                                          AS observed_days
        FROM     station_day d
        JOIN     stations s ON d.station_id = s.station_id
        WHERE    d.prcp_mm IS NOT NULL
        GROUP BY s.governorate
        HAVING   COUNT(*) >= 365
        ORDER BY mean_annual_prcp_mm DESC
    """).toPandas()
    dump(q5, "q5_rainfall_by_governorate.csv")

    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9.6, 4))
    a1.barh(q5["governorate"][::-1], q5["mean_annual_prcp_mm"][::-1], color=PALETTE[0])
    a1.set_xlabel("Mean annual rainfall (mm)")
    a1.set_title("Q5 - Mean annual rainfall")
    a2.barh(q5["governorate"][::-1], q5["pct_rain_days"][::-1], color=PALETTE[2])
    a2.set_xlabel("% of days with ≥ 1 mm")
    a2.set_title("Q5 - Rain-day frequency")
    for ax in (a1, a2):
        ax.tick_params(labelsize=7.5)
    save(fig, "q5_rainfall_by_governorate.png")

    # ------------------------------------------------------------------ #
    # Data-coverage timeline (supports the limitations section)           #
    # ------------------------------------------------------------------ #
    cov = spark.sql("""
        SELECT station_id, station_name, MIN(year) AS first_year, MAX(year) AS last_year,
               COUNT(*) AS station_days
        FROM   station_day GROUP BY station_id, station_name ORDER BY first_year
    """).toPandas()
    dump(cov, "phase2_station_coverage.csv")

    fig, ax = plt.subplots(figsize=(8, 5))
    for i, row in cov.reset_index(drop=True).iterrows():
        ax.hlines(i, row["first_year"], row["last_year"],
                  color=PALETTE[i % len(PALETTE)], lw=5, alpha=0.85)
    ax.set_yticks(range(len(cov)))
    ax.set_yticklabels(cov["station_name"], fontsize=7)
    ax.set_xlabel("Year")
    ax.set_title("Observation period covered by each station")
    save(fig, "phase2_station_coverage.png")

    spark.stop()
    print("\nPhase 2 EDA complete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
