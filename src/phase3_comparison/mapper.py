#!/usr/bin/env python3
"""
Hadoop Streaming MAPPER.

Task: for every (governorate, year-month) compute the count, mean and maximum
of the daily maximum temperature.

Input  (stdin) : CSV lines  station_id,governorate,obs_date,tmax_c
Output (stdout): key \t sum,count,max

The value is emitted as a (sum, count, max) triple rather than a bare
temperature so that the same aggregation logic is associative and commutative,
which is what allows combiner.py to run as a map-side combiner.
"""
import sys


def main() -> None:
    for line in sys.stdin:
        line = line.rstrip("\n").rstrip("\r")
        if not line:
            continue
        parts = line.split(",")
        if len(parts) < 4:
            continue
        _station_id, governorate, obs_date, tmax = parts[0], parts[1], parts[2], parts[3]
        # Skip the CSV header if it is shipped with the split.
        if _station_id == "station_id":
            continue
        if not tmax or len(obs_date) < 7:
            continue
        try:
            value = float(tmax)
        except ValueError:
            continue
        key = f"{governorate}|{obs_date[:7]}"          # governorate|YYYY-MM
        sys.stdout.write(f"{key}\t{value},1,{value}\n")


if __name__ == "__main__":
    main()
