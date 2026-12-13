#!/usr/bin/env python3
"""
Hadoop Streaming COMBINER.

Runs on the map side over the mapper's locally sorted output and collapses all
records that share a key into a single partial aggregate, which cuts the volume
of data shuffled across the network.

Input  (stdin) : key \t sum,count,max   (sorted by key)
Output (stdout): key \t sum,count,max   (one line per key, same format)

Because the format in equals the format out, the reducer is unchanged whether
or not the combiner runs - the property Hadoop requires of any combiner.
"""
import sys


def emit(key, total, count, maximum) -> None:
    if key is not None:
        sys.stdout.write(f"{key}\t{total},{count},{maximum}\n")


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
