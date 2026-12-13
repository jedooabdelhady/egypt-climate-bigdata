#!/usr/bin/env python3
"""
Phase 4 - Advanced analytics with Spark MLlib (Machine Learning track).

Supervised problem
------------------
Predict a station's daily maximum temperature (TMAX) from its location, the
time of year, the same day's minimum temperature and rainfall, and the two
preceding days' maxima.  Three algorithms are trained and compared:

    * Linear Regression          (interpretable baseline)
    * Random Forest Regression   (non-linear, bagged trees)
    * Gradient-Boosted Trees     (non-linear, boosted trees)

Evaluation uses RMSE, MAE and R² on a chronological hold-out split
(train <= 2014, test >= 2015), which never lets the model see the future -
a random split would leak information in a time series.

Unsupervised problem
--------------------
K-Means clustering of the 23 stations on their 12-month temperature and
rainfall climatology, to see whether the data recovers Egypt's climate zones
without being told the governorate.

Usage:
    python src/phase4_mllib/ml_models.py
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib                                              # noqa: E402
matplotlib.use("Agg")
import matplotlib.pyplot as plt                                # noqa: E402
import pandas as pd                                            # noqa: E402

from pyspark.ml import Pipeline                                # noqa: E402
from pyspark.ml.clustering import KMeans                       # noqa: E402
from pyspark.ml.evaluation import (                            # noqa: E402
    ClusteringEvaluator,
    RegressionEvaluator,
)
from pyspark.ml.feature import (                               # noqa: E402
    OneHotEncoder,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.regression import (                            # noqa: E402
    GBTRegressor,
    LinearRegression,
    RandomForestRegressor,
)
from pyspark.sql import Window, functions as F                 # noqa: E402

from common.spark_utils import build_spark, project_path       # noqa: E402

FIG = project_path("results", "figures")
TAB = project_path("results", "tables")
SPLIT_YEAR = 2015

NUMERIC_FEATURES = [
    "latitude", "longitude", "elevation_m",
    "doy_sin", "doy_cos",
    "tmin_c", "prcp_filled_mm",
    "tmax_lag1", "tmax_lag2",
    "year",
]

PALETTE = ["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00",
           "#56B4E9", "#8C564B", "#333333"]

plt.rcParams.update({"figure.dpi": 150, "savefig.dpi": 150,
                     "savefig.bbox": "tight", "font.size": 9,
                     "axes.grid": True, "grid.alpha": 0.25,
                     "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titlesize": 11, "axes.titleweight": "bold"})


def build_features(station_day):
    """Engineer the model matrix: cyclical day-of-year plus two lagged targets."""
    window = Window.partitionBy("station_id").orderBy("obs_date")
    return (
        station_day
        .filter(F.col("tmax_c").isNotNull() & F.col("tmin_c").isNotNull())
        .withColumn("prcp_filled_mm", F.coalesce("prcp_mm", F.lit(0.0)))
        .withColumn("doy_sin", F.sin(2 * F.lit(3.141592653589793)
                                     * F.col("day_of_year") / 365.25))
        .withColumn("doy_cos", F.cos(2 * F.lit(3.141592653589793)
                                     * F.col("day_of_year") / 365.25))
        .withColumn("prev_date1", F.lag("obs_date", 1).over(window))
        .withColumn("prev_date2", F.lag("obs_date", 2).over(window))
        .withColumn("tmax_lag1", F.lag("tmax_c", 1).over(window))
        .withColumn("tmax_lag2", F.lag("tmax_c", 2).over(window))
        # Only keep lags that really are the previous calendar days - station
        # records contain gaps, and a "lag" across a three-year gap is noise.
        .filter(
            (F.datediff("obs_date", "prev_date1") == 1)
            & (F.datediff("obs_date", "prev_date2") == 2)
        )
        .select(
            "station_id", "station_name", "governorate", "climate_region",
            "obs_date", "month", "tmax_c", *NUMERIC_FEATURES,
        )
    )


def regression_experiment(spark, features):
    train = features.filter(F.col("year") < SPLIT_YEAR).cache()
    test = features.filter(F.col("year") >= SPLIT_YEAR).cache()
    n_train, n_test = train.count(), test.count()
    print(f"train rows (<= {SPLIT_YEAR - 1}): {n_train:,}")
    print(f"test  rows (>= {SPLIT_YEAR}): {n_test:,}\n")

    indexer = StringIndexer(inputCol="climate_region", outputCol="region_idx",
                            handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["region_idx"], outputCols=["region_vec"],
                            handleInvalid="keep")
    assembler = VectorAssembler(inputCols=NUMERIC_FEATURES + ["region_vec"],
                                outputCol="features_raw", handleInvalid="skip")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                            withMean=True, withStd=True)
    prep = [indexer, encoder, assembler, scaler]

    models = {
        "Linear Regression": LinearRegression(
            featuresCol="features", labelCol="tmax_c", maxIter=100, regParam=0.01,
            elasticNetParam=0.0),
        "Random Forest": RandomForestRegressor(
            featuresCol="features", labelCol="tmax_c", numTrees=60, maxDepth=10,
            seed=42),
        "Gradient-Boosted Trees": GBTRegressor(
            featuresCol="features", labelCol="tmax_c", maxIter=60, maxDepth=5,
            seed=42),
    }

    evaluators = {
        metric: RegressionEvaluator(labelCol="tmax_c", predictionCol="prediction",
                                    metricName=metric)
        for metric in ("rmse", "mae", "r2")
    }

    # Baseline: predict yesterday's maximum ("persistence forecast").
    persistence = test.withColumn("prediction", F.col("tmax_lag1"))
    rows = [{
        "model": "Persistence baseline (yesterday's TMAX)",
        "train_seconds": 0.0,
        **{m: round(ev.evaluate(persistence), 4) for m, ev in evaluators.items()},
    }]

    fitted, predictions = {}, {}
    for name, estimator in models.items():
        start = time.perf_counter()
        pipeline = Pipeline(stages=prep + [estimator]).fit(train)
        train_seconds = time.perf_counter() - start
        preds = pipeline.transform(test).cache()
        scores = {m: round(ev.evaluate(preds), 4) for m, ev in evaluators.items()}
        rows.append({"model": name, "train_seconds": round(train_seconds, 2), **scores})
        fitted[name] = pipeline
        predictions[name] = preds
        print(f"  {name:<24} RMSE={scores['rmse']:.3f}  "
              f"MAE={scores['mae']:.3f}  R2={scores['r2']:.4f}  "
              f"({train_seconds:.1f}s to train)")

    results = pd.DataFrame(rows)
    results.to_csv(TAB / "phase4_model_comparison.csv", index=False)
    print("\n", results.to_string(index=False), "\n")
    return results, fitted, predictions, test


def plot_model_comparison(results: pd.DataFrame) -> None:
    sub = results[results["model"] != "Persistence baseline (yesterday's TMAX)"]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9.6, 4))
    a1.bar(range(len(results)), results["rmse"],
           color=[PALETTE[i % len(PALETTE)] for i in range(len(results))])
    a1.set_xticks(range(len(results)))
    a1.set_xticklabels([m.replace(" (yesterday's TMAX)", "").replace(" ", "\n")
                        for m in results["model"]], fontsize=7)
    a1.set_ylabel("RMSE (°C) - lower is better")
    a1.set_title("Test-set error by model")
    for i, v in enumerate(results["rmse"]):
        a1.text(i, v + 0.03, f"{v:.2f}", ha="center", fontsize=7.5)

    a2.bar(range(len(sub)), sub["r2"],
           color=[PALETTE[(i + 1) % len(PALETTE)] for i in range(len(sub))])
    a2.set_xticks(range(len(sub)))
    a2.set_xticklabels([m.replace(" ", "\n") for m in sub["model"]], fontsize=7)
    a2.set_ylabel("R² - higher is better")
    a2.set_ylim(0, 1)
    a2.set_title("Variance explained")
    for i, v in enumerate(sub["r2"]):
        a2.text(i, v + 0.015, f"{v:.3f}", ha="center", fontsize=7.5)
    fig.suptitle("Phase 4 - MLlib regression models, chronological hold-out "
                 f"(test = {SPLIT_YEAR}+)", fontweight="bold", y=1.02)
    fig.savefig(FIG / "phase4_model_comparison.png")
    plt.close(fig)
    print(f"  [fig] {FIG / 'phase4_model_comparison.png'}")


def plot_diagnostics(predictions: dict) -> None:
    name, preds = next(iter(predictions.items()))
    sample = (preds.select("tmax_c", "prediction", "obs_date", "governorate")
              .sample(fraction=0.08, seed=42).toPandas())

    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9.6, 4.2))
    a1.scatter(sample["tmax_c"], sample["prediction"], s=3, alpha=0.18,
               color=PALETTE[0], edgecolors="none")
    lo = min(sample["tmax_c"].min(), sample["prediction"].min())
    hi = max(sample["tmax_c"].max(), sample["prediction"].max())
    a1.plot([lo, hi], [lo, hi], color=PALETTE[1], lw=1.4, ls="--", label="perfect fit")
    a1.set_xlabel("Observed TMAX (°C)")
    a1.set_ylabel("Predicted TMAX (°C)")
    a1.set_title(f"Predicted vs observed — {name}")
    a1.legend(frameon=False, fontsize=8)

    residuals = sample["prediction"] - sample["tmax_c"]
    a2.hist(residuals, bins=60, color=PALETTE[2], alpha=0.9)
    a2.axvline(0, color=PALETTE[1], lw=1.4, ls="--")
    a2.set_xlabel("Prediction error (°C)")
    a2.set_ylabel("Test-set days")
    a2.set_title(f"Residual distribution (mean {residuals.mean():+.2f} °C, "
                 f"sd {residuals.std():.2f} °C)")
    fig.savefig(FIG / "phase4_prediction_diagnostics.png")
    plt.close(fig)
    print(f"  [fig] {FIG / 'phase4_prediction_diagnostics.png'}")


def plot_feature_importance(pipeline, name: str) -> None:
    model = pipeline.stages[-1]
    importances = model.featureImportances.toArray()
    labels = NUMERIC_FEATURES + [f"region_{i}" for i in
                                 range(len(importances) - len(NUMERIC_FEATURES))]
    pdf = (pd.DataFrame({"feature": labels[:len(importances)],
                         "importance": importances})
           .sort_values("importance", ascending=False).head(12))
    pdf.to_csv(TAB / "phase4_feature_importance.csv", index=False)

    fig, ax = plt.subplots(figsize=(7, 4))
    ax.barh(pdf["feature"][::-1], pdf["importance"][::-1], color=PALETTE[2])
    ax.set_xlabel("Gini importance")
    ax.set_title(f"Phase 4 - Feature importance ({name})")
    fig.savefig(FIG / "phase4_feature_importance.png")
    plt.close(fig)
    print(f"  [fig] {FIG / 'phase4_feature_importance.png'}")


def clustering_experiment(station_day) -> None:
    """K-Means over each station's monthly temperature / rainfall climatology."""
    monthly = (
        station_day.filter(F.col("tmax_c").isNotNull())
        .groupBy("station_id", "station_name", "governorate", "climate_region")
        .pivot("month", list(range(1, 13)))
        .agg(F.avg("tmax_c"))
    )
    month_cols = [str(m) for m in range(1, 13)]
    monthly = monthly.dropna(subset=month_cols)

    assembler = VectorAssembler(inputCols=month_cols, outputCol="raw")
    scaler = StandardScaler(inputCol="raw", outputCol="features",
                            withMean=True, withStd=True)

    scores = []
    for k in range(2, 7):
        pipeline = Pipeline(stages=[assembler, scaler,
                                    KMeans(k=k, seed=42, featuresCol="features")])
        model = pipeline.fit(monthly)
        preds = model.transform(monthly)
        silhouette = ClusteringEvaluator(featuresCol="features").evaluate(preds)
        scores.append({"k": k, "silhouette": round(silhouette, 4)})
        print(f"  k={k}: silhouette={silhouette:.4f}")

    score_df = pd.DataFrame(scores)
    score_df.to_csv(TAB / "phase4_kmeans_silhouette.csv", index=False)
    best_k = int(score_df.loc[score_df["silhouette"].idxmax(), "k"])
    print(f"  best k = {best_k}")

    pipeline = Pipeline(stages=[assembler, scaler,
                                KMeans(k=best_k, seed=42, featuresCol="features")])
    final = pipeline.fit(monthly).transform(monthly)
    assigned = (final.select("station_id", "station_name", "governorate",
                             "climate_region", "prediction", *month_cols)
                .orderBy("prediction", "station_name").toPandas())
    assigned.rename(columns={"prediction": "cluster"}, inplace=True)
    assigned.to_csv(TAB / "phase4_station_clusters.csv", index=False)
    print(assigned[["station_name", "governorate", "climate_region",
                    "cluster"]].to_string(index=False))

    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4.2))
    for cluster, grp in assigned.groupby("cluster"):
        for _, row in grp.iterrows():
            a1.plot(range(1, 13), [row[c] for c in month_cols],
                    color=PALETTE[int(cluster) % len(PALETTE)], alpha=0.7, lw=1.2)
        a1.plot([], [], color=PALETTE[int(cluster) % len(PALETTE)],
                label=f"cluster {int(cluster)} (n={len(grp)})", lw=2.4)
    a1.set_xticks(range(1, 13))
    a1.set_xlabel("Month")
    a1.set_ylabel("Mean TMAX (°C)")
    a1.set_title(f"K-Means station climatologies (k={best_k})")
    a1.legend(frameon=False, fontsize=7.5)

    a2.plot(score_df["k"], score_df["silhouette"], marker="o", color=PALETTE[1], lw=2)
    a2.axvline(best_k, color=PALETTE[0], ls="--", lw=1.2)
    a2.set_xlabel("k")
    a2.set_ylabel("Silhouette score")
    a2.set_title("Choosing k")
    fig.savefig(FIG / "phase4_station_clusters.png")
    plt.close(fig)
    print(f"  [fig] {FIG / 'phase4_station_clusters.png'}")


def main() -> int:
    FIG.mkdir(parents=True, exist_ok=True)
    TAB.mkdir(parents=True, exist_ok=True)

    spark = build_spark("BDA-Phase4-MLlib", shuffle_partitions=16)
    print(f"Spark {spark.version}\n")

    station_day = spark.read.parquet(
        str(project_path("data", "clean", "station_day.parquet"))
    )

    print("=== Supervised: next-day maximum temperature ===")
    features = build_features(station_day).cache()
    print(f"modelling rows (complete lag windows): {features.count():,}")
    results, fitted, predictions, _ = regression_experiment(spark, features)

    best_name = (results[results["model"] != "Persistence baseline (yesterday's TMAX)"]
                 .sort_values("rmse").iloc[0]["model"])
    print(f"best model: {best_name}\n")

    plot_model_comparison(results)
    plot_diagnostics({best_name: predictions[best_name]})
    if best_name in ("Random Forest", "Gradient-Boosted Trees"):
        plot_feature_importance(fitted[best_name], best_name)
    else:
        plot_feature_importance(fitted["Random Forest"], "Random Forest")

    print("\n=== Unsupervised: K-Means clustering of stations ===")
    clustering_experiment(station_day)

    spark.stop()
    print("\nPhase 4 complete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
