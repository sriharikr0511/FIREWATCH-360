#!/usr/bin/env python3
"""Upload immutable normalized FIRMS CSVs to HDFS with a SHA-256 manifest."""
import argparse, csv, hashlib, json, os, subprocess, sys
import re
from pathlib import Path

def run_hdfs(*args, text=True):
    return subprocess.run([os.environ.get("HDFS_BIN", "hdfs"), "dfs", *args], check=True, capture_output=True, text=text)

def main():
    p=argparse.ArgumentParser(); p.add_argument("--landing", type=Path, default=Path(__file__).absolute().parents[3]/"backend/data/landing/firms"); p.add_argument("--root", default=os.environ.get("FIREWATCH_HDFS_ROOT","/firewatch")); a=p.parse_args()
    files=sorted(a.landing.rglob("*.csv")); manifest=f"{a.root.rstrip('/')}/metadata/manifests/hdfs_upload_manifest.jsonl"
    try:
        try: old=run_hdfs("-cat",manifest).stdout.splitlines()
        except subprocess.CalledProcessError: old=[]
        known={x.get("sha256") for line in old if line.strip() for x in [json.loads(line)]}
        uploaded=existing=records=0
        for file in files:
            digest=hashlib.sha256(file.read_bytes()).hexdigest()
            with file.open(encoding="utf-8-sig",newline="") as f:
                reader=csv.DictReader(f); rows=list(reader)
            if not rows: continue
            source=rows[0].get("source","").strip(); date=rows[0].get("acq_date","").strip()
            if not re.fullmatch(r"VIIRS_[A-Z0-9_]+",source) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}",date) or any(r.get("source","").strip()!=source or r.get("acq_date","").strip()!=date for r in rows): raise ValueError(f"{file}: rows must have consistent VIIRS source and ISO acquisition date")
            dest=f"{a.root.rstrip('/')}/landing/firms/source={source}/acq_date={date}/sha256-{digest}.csv"
            if digest not in known:
                run_hdfs("-mkdir","-p",str(Path(dest).parent).replace("\\","/"))
                exists=subprocess.run([os.environ.get("HDFS_BIN","hdfs"),"dfs","-test","-e",dest],capture_output=True)
                if exists.returncode != 0:
                    run_hdfs("-put",str(file),dest); uploaded+=1; records+=len(rows)
                item={"sha256":digest,"source":source,"acq_date":date,"records":len(rows),"path":dest,"filename":file.name}
                run_hdfs("-mkdir","-p",f"{a.root.rstrip('/')}/metadata/manifests")
                proc=subprocess.run([os.environ.get("HDFS_BIN","hdfs"),"dfs","-appendToFile","-",manifest],input=(json.dumps(item)+"\n"),text=True,capture_output=True)
                if proc.returncode: raise RuntimeError(proc.stderr)
                known.add(digest)
            else: existing+=1
        print(json.dumps({"status":"SUCCESS","files_discovered":len(files),"files_uploaded":uploaded,"files_existing":existing,"records_uploaded":records,"hdfs_root":a.root}))
    except (OSError,ValueError,RuntimeError,subprocess.CalledProcessError) as e:
        detail = e.stderr.strip() if isinstance(e, subprocess.CalledProcessError) and e.stderr else str(e)
        print(f"HDFS upload failed: {detail}",file=sys.stderr); return 2
    return 0
if __name__=="__main__": raise SystemExit(main())
