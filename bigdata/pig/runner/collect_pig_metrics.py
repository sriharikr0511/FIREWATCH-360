"""HDFS output inspection helpers. Counts are read from actual Pig part files."""
import csv
import os
import subprocess

HDFS = os.environ.get("HDFS_BIN", "hdfs")

def hdfs(*args):
    return subprocess.run([HDFS, "dfs", *args], check=True, text=True, capture_output=True)

def part_files(path: str) -> list[str]:
    result = hdfs("-ls", path)
    files=[]
    for line in result.stdout.splitlines():
        cols=line.split()
        if len(cols)>=8 and cols[0].startswith("-") and cols[-1].rsplit("/",1)[-1].startswith("part-"):
            files.append(cols[-1])
    return files

def count_rows(path: str) -> int:
    files=part_files(path)
    if not files: return 0
    proc=subprocess.Popen([HDFS,"dfs","-cat",*files],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding="utf-8")
    assert proc.stdout is not None
    count=sum(1 for line in proc.stdout if line.strip())
    _,err=proc.communicate()
    if proc.returncode: raise RuntimeError(f"Could not inspect HDFS output {path}: {err.strip()}")
    return count

def sum_column(path: str, index: int) -> int:
    files=part_files(path)
    if not files: return 0
    proc=subprocess.Popen([HDFS,"dfs","-cat",*files],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding="utf-8")
    assert proc.stdout is not None
    total=0
    for row in csv.reader(proc.stdout):
        if row and len(row)>index:
            try: total+=int(float(row[index]))
            except ValueError: pass
    _,err=proc.communicate()
    if proc.returncode: raise RuntimeError(f"Could not inspect HDFS output {path}: {err.strip()}")
    return total
