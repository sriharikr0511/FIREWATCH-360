"""HDFS output inspection helpers. Counts are read from actual Pig part files."""
import csv
import os
import subprocess
from pathlib import Path

HDFS = os.environ.get("HDFS_BIN", "hdfs")

def hdfs(*args):
    return subprocess.run([HDFS, "dfs", *args], check=True, text=True, capture_output=True)

def part_files(path: Path) -> list[Path]:
    """Part files of one STORE directory that has been fetched from HDFS."""
    return sorted(p for p in path.glob("part-*") if p.is_file())

def count_rows(path: Path) -> int:
    total=0
    for part in part_files(path):
        with part.open(encoding="utf-8",errors="replace") as stream:
            total+=sum(1 for line in stream if line.strip())
    return total

def sum_column(path: Path, index: int) -> int:
    total=0
    for part in part_files(path):
        with part.open(encoding="utf-8",errors="replace",newline="") as stream:
            for row in csv.reader(stream):
                if len(row)>index:
                    try: total+=int(float(row[index]))
                    except ValueError: pass
    return total
