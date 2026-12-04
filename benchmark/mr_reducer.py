#!/usr/bin/env python3
"""Hadoop Streaming reducer for the benchmark subtask: input sorted by "location_id|day".
Output: location_id<TAB>day<TAB>n_events<TAB>weight_sum."""
import sys


def main() -> None:
    key, n, total = None, 0, 0.0
    out = sys.stdout

    def emit():
        location_id, day = key.split("|")
        out.write(f"{location_id}\t{day}\t{n}\t{round(total, 6)!r}\n")

    for line in sys.stdin:
        k, value = line.rstrip("\r\n").split("\t")
        if k != key:
            if key is not None:
                emit()
            key, n, total = k, 0, 0.0
        n += 1
        total += float(value)
    if key is not None:
        emit()


if __name__ == "__main__":
    main()
