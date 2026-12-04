#!/usr/bin/env python3
"""Hadoop Streaming mapper for the benchmark subtask (see subtask.py).

Input: tab-separated event lines in subtask.COLUMNS order (benchmark/extract_tsv.py).
Output: "location_id|day<TAB>weight" per matched (event, location).
    hadoop jar hadoop-streaming.jar -files mr_mapper.py,mr_reducer.py,subtask.py,spec.json \\
        -mapper "python3 mr_mapper.py spec.json" -reducer "python3 mr_reducer.py" ...
"""
import sys

from subtask import COLUMNS, load_spec, match


def main() -> None:
    spec = load_spec(sys.argv[1])
    out = sys.stdout
    for line in sys.stdin:
        fields = line.rstrip("\r\n").split("\t")
        if len(fields) != len(COLUMNS):
            continue
        for location_id, day, weight in match(spec, dict(zip(COLUMNS, fields))):
            out.write(f"{location_id}|{day}\t{weight!r}\n")


if __name__ == "__main__":
    main()
