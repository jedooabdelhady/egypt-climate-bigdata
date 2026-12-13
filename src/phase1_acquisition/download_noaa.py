#!/usr/bin/env python3
"""
Phase 1 - Dataset acquisition.

Downloads the per-station GHCN-Daily CSV files for all 23 NOAA weather stations
in Egypt, plus the station-metadata dimension table, into `data/raw/`.

The raw files are NOT committed to the repository (see .gitignore); run this
script once to reproduce them.

Usage:
    python src/phase1_acquisition/download_noaa.py
    python src/phase1_acquisition/download_noaa.py --out data/raw --force
"""
from __future__ import annotations

import argparse
import csv
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.stations import (  # noqa: E402
    NOAA_ACCESS_URL,
    STATION_IDS,
    STATION_META,
)

USER_AGENT = "bda-final-project/1.0 (academic coursework; python-urllib)"
RETRIES = 4
TIMEOUT = 300


def download(url: str, dest: Path, force: bool = False) -> int:
    """Download `url` to `dest`, retrying on transient network errors."""
    if dest.exists() and not force and dest.stat().st_size > 0:
        print(f"  [skip] {dest.name} already present ({dest.stat().st_size:,} bytes)")
        return dest.stat().st_size

    last_error: Exception | None = None
    for attempt in range(1, RETRIES + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                payload = resp.read()
            dest.write_bytes(payload)
            print(f"  [ok]   {dest.name} ({len(payload):,} bytes)")
            return len(payload)
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError) as exc:
            last_error = exc
            wait = 2 ** attempt
            print(f"  [retry {attempt}/{RETRIES}] {dest.name}: {exc} -- waiting {wait}s")
            time.sleep(wait)

    raise RuntimeError(f"failed to download {url}: {last_error}")


def write_station_dimension(out_dir: Path) -> Path:
    """Write the small station dimension table (committed to the repo)."""
    dim_path = out_dir / "stations_egypt.csv"
    rows = []
    for station_id in STATION_IDS:
        name, governorate, region = STATION_META[station_id]
        rows.append(
            {
                "station_id": station_id,
                "station_name": name,
                "governorate": governorate,
                "climate_region": region,
            }
        )
    with dim_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"  [ok]   {dim_path.name} ({len(rows)} stations)")
    return dim_path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="data/raw", help="output directory")
    parser.add_argument("--force", action="store_true", help="re-download existing files")
    args = parser.parse_args()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    print(f"Downloading {len(STATION_IDS)} Egyptian GHCN-Daily stations -> {out_dir}/")
    total = 0
    for station_id in STATION_IDS:
        url = NOAA_ACCESS_URL.format(station_id=station_id)
        total += download(url, out_dir / f"{station_id}.csv", force=args.force)

    write_station_dimension(Path("data"))

    print(f"\nDone. {len(STATION_IDS)} station files, {total:,} bytes "
          f"({total / 1_048_576:.1f} MiB) in {out_dir}/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
