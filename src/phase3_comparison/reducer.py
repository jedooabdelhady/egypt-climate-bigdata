#!/usr/bin/env python3
"""
Hadoop Streaming REDUCER.

Input  (stdin) : key \t sum,count,max   (sorted by key; possibly pre-aggregated
                 by combiner.py)
Output (stdout): governorate \t year_month \t n_days \t mean_tmax \t max_tmax
"""
import sys


def emit(key, total, count, maximum) -> None:
    if key is None or count == 0:
        return
    governorate, _, year_month = key.partition("|")
    mean = total / count
    sys.stdout.write(
        f"{governorate}\t{year_month}\t{count}\t{mean:.4f}\t{maximum:.1f}\n"
    )


def main() -> None:
    current_key = None
    total = 0.0
    count = 0
    maximum = float("-inf")

    for line in sys.stdin:
        line = line.rstrip("\n").rstrip("\r")
        if not line:
            continue
        key, _, payload = line.partition("\t")
        try:
            part_sum, part_count, part_max = payload.split(",")
            part_sum = float(part_sum)
            part_count = int(part_count)
            part_max = float(part_max)
        except ValueError:
            continue

        if key != current_key:
            emit(current_key, total, count, maximum)
            current_key, total, count, maximum = key, 0.0, 0, float("-inf")

        total += part_sum
        count += part_count
        if part_max > maximum:
            maximum = part_max

    emit(current_key, total, count, maximum)


if __name__ == "__main__":
    main()
