#!/usr/bin/env python3
"""
Derives the headline numbers quoted in the report's "Analytical Insights"
section, and corrects the one trap in a station-based climate record: the set
of reporting stations changes over time, so a raw national average mixes a
change in climate with a change in which stations were switched on.

Every figure below is therefore computed on a *balanced panel* - only stations
that reported in both the earlier and the later window.

Usage:
    python src/phase2_cleaning_eda/insights.py
"""
from __future__ import annotations

import json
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
EARLY = (1961, 1990)       # WMO standard reference period
LATE = (1996, 2025)        # most recent 30 years with good coverage

plt.rcParams.update({"figure.dpi": 150, "savefig.dpi": 150, "savefig.bbox": "tight",
                     "font.size": 9, "axes.grid": True, "grid.alpha": 0.25,
                     "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titlesize": 11, "axes.titleweight": "bold"})
PALETTE = ["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00"]


def main() -> int:
    spark = build_spark("BDA-Insights")
    sd = spark.read.parquet(str(project_path("data", "clean", "station_day.parquet")))
    sd.createOrReplaceTempView("station_day")

    findings: dict[str, object] = {}

    # ----------------------------------------------------------------- #
    # Balanced panel: stations present in BOTH reference windows         #
    # ----------------------------------------------------------------- #
    def window_stats(lo: int, hi: int):
        return (
            sd.filter(F.col("year").between(lo, hi) & F.col("tmax_c").isNotNull())
            .groupBy("station_id", "station_name", "governorate", "climate_region")
            .agg(F.avg("tmax_c").alias("mean_tmax"),
                 F.avg("tmin_c").alias("mean_tmin"),
                 F.avg("temp_range_c").alias("mean_range"),
                 F.avg(F.col("is_hot_day").cast("double")).alias("hot_rate"),
                 F.count("*").alias("days"))
            .filter(F.col("days") >= 2000)      # at least ~6 usable years
        )

    early = window_stats(*EARLY)
    late = window_stats(*LATE)
    panel = (
        early.alias("e").join(late.alias("l"), "station_id")
        .select(
            F.col("station_id"),
            F.col("e.station_name").alias("station_name"),
            F.col("e.governorate").alias("governorate"),
            F.col("e.climate_region").alias("climate_region"),
            F.round("e.mean_tmax", 2).alias("tmax_early"),
            F.round("l.mean_tmax", 2).alias("tmax_late"),
            F.round(F.col("l.mean_tmax") - F.col("e.mean_tmax"), 2).alias("tmax_delta"),
            F.round(F.col("l.mean_tmin") - F.col("e.mean_tmin"), 2).alias("tmin_delta"),
            F.round(F.col("l.mean_range") - F.col("e.mean_range"), 2).alias("range_delta"),
            F.round(100 * F.col("e.hot_rate"), 2).alias("pct_hot_early"),
            F.round(100 * F.col("l.hot_rate"), 2).alias("pct_hot_late"),
        )
        .orderBy(F.desc("tmax_delta"))
    )
    panel_pdf = panel.toPandas()
    panel_pdf.to_csv(TAB / "insight_balanced_panel.csv", index=False)
    print(f"balanced panel: {len(panel_pdf)} stations reporting in both "
          f"{EARLY[0]}-{EARLY[1]} and {LATE[0]}-{LATE[1]}\n")
    print(panel_pdf.to_string(index=False), "\n")

    findings["balanced_panel_stations"] = len(panel_pdf)
    findings["early_window"] = f"{EARLY[0]}-{EARLY[1]}"
    findings["late_window"] = f"{LATE[0]}-{LATE[1]}"
    findings["mean_tmax_change_c"] = round(float(panel_pdf["tmax_delta"].mean()), 2)
    findings["mean_tmin_change_c"] = round(float(panel_pdf["tmin_delta"].mean()), 2)
    findings["mean_range_change_c"] = round(float(panel_pdf["range_delta"].mean()), 2)
    findings["stations_that_warmed"] = int((panel_pdf["tmax_delta"] > 0).sum())
    findings["fastest_warming_station"] = str(panel_pdf.iloc[0]["station_name"])
    findings["fastest_warming_delta_c"] = float(panel_pdf.iloc[0]["tmax_delta"])
    findings["hot_day_pct_early"] = round(float(panel_pdf["pct_hot_early"].mean()), 2)
    findings["hot_day_pct_late"] = round(float(panel_pdf["pct_hot_late"].mean()), 2)

    fig, ax = plt.subplots(figsize=(7.6, 4.4))
    ordered = panel_pdf.sort_values("tmax_delta")
    colours = [PALETTE[1] if v > 0 else PALETTE[0] for v in ordered["tmax_delta"]]
    ax.barh(ordered["station_name"], ordered["tmax_delta"], color=colours)
    ax.axvline(0, color="#333", lw=1)
    ax.set_xlabel("Change in mean daily maximum (°C)")
    ax.set_title(f"Warming per station, {LATE[0]}-{LATE[1]} minus {EARLY[0]}-{EARLY[1]}\n"
                 "(balanced panel: only stations reporting in both windows)")
    ax.tick_params(labelsize=7.5)
    fig.savefig(FIG / "insight_balanced_warming.png")
    plt.close(fig)
    print(f"  [fig] {FIG / 'insight_balanced_warming.png'}")

    # ----------------------------------------------------------------- #
    # Coastal vs desert contrast, and the hottest/coolest places         #
    # ----------------------------------------------------------------- #
    region = spark.sql("""
        SELECT climate_region,
               ROUND(AVG(tmax_c), 2)       AS mean_tmax,
               ROUND(AVG(temp_range_c), 2) AS mean_diurnal_range,
               ROUND(100.0 * AVG(CAST(is_hot_day AS DOUBLE)), 2) AS pct_hot_days,
               COUNT(*) AS days
        FROM   station_day WHERE tmax_c IS NOT NULL
        GROUP BY climate_region ORDER BY mean_tmax DESC
    """).toPandas()
    region.to_csv(TAB / "insight_region_summary.csv", index=False)
    print(region.to_string(index=False), "\n")
    findings["hottest_region"] = str(region.iloc[0]["climate_region"])
    findings["hottest_region_tmax"] = float(region.iloc[0]["mean_tmax"])
    findings["coolest_region"] = str(region.iloc[-1]["climate_region"])
    findings["coolest_region_tmax"] = float(region.iloc[-1]["mean_tmax"])
    findings["region_tmax_spread_c"] = round(
        float(region.iloc[0]["mean_tmax"] - region.iloc[-1]["mean_tmax"]), 2)
    widest = region.sort_values("mean_diurnal_range", ascending=False).iloc[0]
    narrowest = region.sort_values("mean_diurnal_range").iloc[0]
    findings["widest_diurnal_region"] = str(widest["climate_region"])
    findings["widest_diurnal_range_c"] = float(widest["mean_diurnal_range"])
    findings["narrowest_diurnal_region"] = str(narrowest["climate_region"])
    findings["narrowest_diurnal_range_c"] = float(narrowest["mean_diurnal_range"])

    # ----------------------------------------------------------------- #
    # Summer heat-season length: days per year at or above 40 °C         #
    # ----------------------------------------------------------------- #
    heat = spark.sql(f"""
        SELECT station_name,
               CASE WHEN year BETWEEN {EARLY[0]} AND {EARLY[1]} THEN 'early'
                    WHEN year BETWEEN {LATE[0]} AND {LATE[1]}  THEN 'late' END AS window,
               SUM(is_hot_day) / COUNT(DISTINCT year) AS hot_days_per_year
        FROM   station_day
        WHERE  tmax_c IS NOT NULL
          AND (year BETWEEN {EARLY[0]} AND {EARLY[1]}
               OR year BETWEEN {LATE[0]} AND {LATE[1]})
        GROUP BY station_name, window
    """).toPandas().dropna()
    pivot = heat.pivot(index="station_name", columns="window",
                       values="hot_days_per_year").dropna()
    pivot["change"] = (pivot["late"] - pivot["early"]).round(1)
    pivot.round(1).to_csv(TAB / "insight_hot_days_per_year.csv")
    print(pivot.round(1).to_string(), "\n")
    findings["mean_hot_days_per_year_early"] = round(float(pivot["early"].mean()), 1)
    findings["mean_hot_days_per_year_late"] = round(float(pivot["late"].mean()), 1)
    findings["extra_hot_days_per_year"] = round(
        float(pivot["late"].mean() - pivot["early"].mean()), 1)

    # ----------------------------------------------------------------- #
    # Rainfall concentration                                             #
    # ----------------------------------------------------------------- #
    rain = pd.read_csv(TAB / "q5_rainfall_by_governorate.csv")
    findings["wettest_governorate"] = str(rain.iloc[0]["governorate"])
    findings["wettest_mm"] = float(rain.iloc[0]["mean_annual_prcp_mm"])
    findings["driest_governorate"] = str(rain.iloc[-2]["governorate"])
    findings["rain_winter_share_pct"] = float(spark.sql("""
        SELECT ROUND(100.0 * SUM(CASE WHEN month IN (10,11,12,1,2,3) THEN prcp_mm ELSE 0 END)
                     / SUM(prcp_mm), 1)
        FROM station_day WHERE prcp_mm IS NOT NULL
    """).first()[0])

    with (TAB / "key_findings.json").open("w", encoding="utf-8") as fh:
        json.dump(findings, fh, indent=2)
    print("key findings:")
    for k, v in findings.items():
        print(f"  {k}: {v}")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
