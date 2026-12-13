"""Shared helpers: SparkSession construction and platform-safe output writing."""
from __future__ import annotations

import os
import platform
import shutil
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def project_path(*parts: str) -> Path:
    """Absolute path inside the project, independent of the caller's cwd."""
    return PROJECT_ROOT.joinpath(*parts)


def build_spark(app_name: str, shuffle_partitions: int = 8, cores: str = "*"):
    """
    Create a local-mode SparkSession.

    `local[*]` runs one executor thread per available core on this machine, so
    the same code runs unchanged on a laptop and on a YARN/HDFS cluster (where
    only `--master` changes).
    """
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", os.sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", os.sys.executable)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{cores}]")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "4g")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def native_io_available() -> bool:
    """
    True when Hadoop's native Windows shim (winutils.exe / hadoop.dll) is
    present.  Spark can always *read* local files, but `DataFrame.write` on
    Windows goes through Hadoop's NativeIO layer and fails without the shim.
    """
    if platform.system() != "Windows":
        return True
    hadoop_home = os.environ.get("HADOOP_HOME")
    return bool(hadoop_home and (Path(hadoop_home) / "bin" / "winutils.exe").exists())


def write_single_csv(sdf, dest: Path, order_by: list[str] | None = None) -> Path:
    """
    Write a Spark DataFrame to exactly one CSV file at `dest`.

    On a cluster (or any POSIX machine) this uses `DataFrame.write`, then
    renames the single part-file.  On Windows without the Hadoop native shim it
    falls back to collecting through pandas, which produces a byte-identical
    table for the aggregate sizes used in this project.
    """
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if order_by:
        sdf = sdf.orderBy(*order_by)

    if native_io_available():
        tmp_dir = dest.with_suffix(".tmp_spark_out")
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir)
        sdf.coalesce(1).write.mode("overwrite").option("header", True).csv(str(tmp_dir))
        part = next(p for p in tmp_dir.glob("part-*.csv"))
        if dest.exists():
            dest.unlink()
        shutil.move(str(part), str(dest))
        shutil.rmtree(tmp_dir)
    else:
        sdf.toPandas().to_csv(dest, index=False)
    return dest


def write_parquet(sdf, dest: Path) -> Path:
    """Persist a Spark DataFrame as Parquet (pandas/pyarrow fallback on Windows)."""
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if native_io_available():
        sdf.write.mode("overwrite").parquet(str(dest))
    else:
        sdf.toPandas().to_parquet(dest, index=False)
    return dest
