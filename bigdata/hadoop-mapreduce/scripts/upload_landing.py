#!/usr/bin/env python3
"""Upload immutable normalized FIRMS CSVs to HDFS with a SHA-256 manifest."""
import argparse, csv, hashlib, json, os, posixpath, shutil, subprocess, sys, tempfile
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
        # Every `hdfs` call starts a JVM (seconds each), so collect the new files
        # first and then work in a handful of batched calls.
        pending=[]
        for file in files:
            digest=hashlib.sha256(file.read_bytes()).hexdigest()
            with file.open(encoding="utf-8-sig",newline="") as f:
                reader=csv.DictReader(f); rows=list(reader)
            if not rows: continue
            source=rows[0].get("source","").strip(); date=rows[0].get("acq_date","").strip()
            if not re.fullmatch(r"VIIRS_[A-Z0-9_]+",source) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}",date) or any(r.get("source","").strip()!=source or r.get("acq_date","").strip()!=date for r in rows): raise ValueError(f"{file}: rows must have consistent VIIRS source and ISO acquisition date")
            dest=f"{a.root.rstrip('/')}/landing/firms/source={source}/acq_date={date}/sha256-{digest}.csv"
            if digest in known: existing+=1; continue
            known.add(digest)
            pending.append((file,{"sha256":digest,"source":source,"acq_date":date,"records":len(rows),"path":dest,"filename":file.name}))
        if pending:
            folders={}
            for file,item in pending:
                folders.setdefault(posixpath.dirname(item["path"]),[]).append((file,item))
            run_hdfs("-mkdir","-p",*sorted(folders),posixpath.dirname(manifest))
            # Files that reached HDFS before an interrupted run recorded them.
            listing=subprocess.run([os.environ.get("HDFS_BIN","hdfs"),"dfs","-ls",*sorted(folders)],capture_output=True,text=True)
            present={cols[-1] for line in (listing.stdout or "").splitlines() if len(cols:=line.split())>=8}
            with tempfile.TemporaryDirectory() as staging:
                for index,(folder,items) in enumerate(sorted(folders.items())):
                    missing=[(file,item) for file,item in items if item["path"] not in present]
                    if not missing: continue
                    # Stage under the content-addressed names so one -put covers the folder.
                    local=Path(staging)/str(index); local.mkdir()
                    staged=[]
                    for file,item in missing:
                        target=local/posixpath.basename(item["path"]); shutil.copyfile(file,target); staged.append(str(target))
                    run_hdfs("-put",*staged,folder)
                    uploaded+=len(missing); records+=sum(item["records"] for _,item in missing)
            lines="".join(json.dumps(item)+"\n" for _,item in pending)
            proc=subprocess.run([os.environ.get("HDFS_BIN","hdfs"),"dfs","-appendToFile","-",manifest],input=lines,text=True,capture_output=True)
            if proc.returncode: raise RuntimeError(proc.stderr)
        print(json.dumps({"status":"SUCCESS","files_discovered":len(files),"files_uploaded":uploaded,"files_existing":existing,"records_uploaded":records,"hdfs_root":a.root}))
    except (OSError,ValueError,RuntimeError,subprocess.CalledProcessError) as e:
        detail = e.stderr.strip() if isinstance(e, subprocess.CalledProcessError) and e.stderr else str(e)
        print(f"HDFS upload failed: {detail}",file=sys.stderr); return 2
    return 0
if __name__=="__main__": raise SystemExit(main())
