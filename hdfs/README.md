# HDFS storage structure

The project stores everything under a single HDFS base directory,
`/user/<username>/bda_project`, split by processing stage so that each phase
reads from the stage before it and never overwrites its own input.

```
/user/<username>/bda_project/
├── raw/
│   └── ghcnd_egypt/              23 files, 33.4 MiB, one CSV per station
│       ├── EG000062306.csv       Mersa Matruh      (3.3 MiB)
│       ├── EG000062414.csv       Aswan             (2.2 MiB)
│       └── ...                   as downloaded from NOAA, unmodified
├── reference/
│   └── stations_egypt.csv        23-row dimension table: station -> governorate,
│                                 climate region (joined in Phase 2)
├── clean/
│   ├── observations_long/        Parquet, 909,787 rows - one row per cleaned
│   │                             observation (station, date, element, value)
│   └── station_day/              Parquet, 311,323 rows - one row per station-day
│                                 with the engineered features
├── input/
│   ├── mr_input_full.csv         262,973 rows, flat CSV consumed by the
│   │                             Hadoop Streaming job (Phase 3)
│   ├── mr_input_50pct.csv        131,486 rows  ┐
│   ├── mr_input_25pct.csv         65,743 rows  ├ deterministic samples
│   └── mr_input_10pct.csv         26,297 rows  ┘ (seed 42) for scalability
└── output/
    └── mr_<input_name>/          MapReduce output: part-00000, part-00001,
                                  _SUCCESS
```

## Why this layout

* **Raw is immutable.** `raw/` holds exactly what NOAA served, so any cleaning
  decision can be re-run and audited from the original bytes.
* **Stage separation.** A Hadoop job refuses to write into an existing output
  directory; keeping `input/` and `output/` apart means a re-run only needs the
  output path cleared.
* **Columnar for analytics, row text for Streaming.** `clean/` is Parquet,
  which Spark reads with predicate push-down and column pruning. Hadoop
  Streaming feeds raw bytes to stdin, so `input/` keeps a plain, headerless CSV.
* **Small dimension table, broadcast join.** `reference/stations_egypt.csv` is
  23 rows, so Phase 2 broadcasts it to every executor instead of shuffling the
  311k-row fact table.

## Block and replication behaviour

GHCN-Daily station files are 0.2–3.3 MiB each, far below the 128 MiB default
HDFS block size, so every file occupies exactly one block. This is the
classic **small-files problem**: 23 files means 23 blocks and 23 NameNode
entries, and a MapReduce job would launch one mapper per file regardless of how
little data each holds. The project works around it by concatenating the clean
data into a single `mr_input_full.csv` before the Streaming job, which is why
Phase 3 reads one file rather than 23.

Replication is set to 1 on the single-node sandbox used for this project and
would be 3 on a production cluster; the commands in `hdfs_setup.sh` are
identical either way.

## Commands used

```bash
bash hdfs/hdfs_setup.sh                       # create layout + upload
hdfs dfs -ls -R  /user/$(whoami)/bda_project  # inspect
hdfs dfs -du -s -h /user/$(whoami)/bda_project
hdfs fsck /user/$(whoami)/bda_project/raw/ghcnd_egypt -files -blocks
```
