#!/usr/bin/env python3
"""Build and run the three FIREWATCH batch jobs strictly on Hadoop YARN."""
import argparse, hashlib, json, os, shutil, subprocess, sys, uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT=Path(__file__).absolute().parents[3]
sys.path.insert(0,str(ROOT/"bigdata"))
from java_env import configure_java_home

PROJECT=ROOT/"bigdata"/"hadoop-mapreduce"
DATA=ROOT/"backend"/"data"/"hadoop"
HDFS_ROOT=os.environ.get("FIREWATCH_HDFS_ROOT","/firewatch")
def command(args, cwd=None): return subprocess.run(args,cwd=cwd,capture_output=True,text=True,check=True)
def build_jar(mvn, jar):
    """Run Maven only when the Java sources changed since the jar was built."""
    digest=hashlib.sha256()
    for source in [PROJECT/"pom.xml",*sorted((PROJECT/"src"/"main").rglob("*.java"))]:
        digest.update(source.name.encode()); digest.update(source.read_bytes().replace(b"\r\n",b"\n"))
    fingerprint=digest.hexdigest(); stamp=PROJECT/"target"/".firewatch-build"
    if jar.is_file() and stamp.is_file() and stamp.read_text(encoding="utf-8")==fingerprint: return
    # The analytical runner needs the current jar, not a test-suite run on
    # every button click. CI and developers can run Maven tests separately.
    command([mvn,"-DskipTests","package"],PROJECT)
    stamp.parent.mkdir(parents=True,exist_ok=True); stamp.write_text(fingerprint,encoding="utf-8")
def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    # The unified pipeline has already uploaded the landing files in its HDFS
    # stage; it passes that stage's counts so the upload is not repeated.
    parser.add_argument("--uploaded-files",type=int); parser.add_argument("--uploaded-records",type=int,default=0)
    args=parser.parse_args(argv)
    jar=PROJECT/"target"/"firewatch-hadoop-mapreduce-1.0.0-shaded.jar"
    bins={n:shutil.which(n) for n in ("java","mvn","hadoop","hdfs","yarn")}
    missing=[n for n,v in bins.items() if not v]
    if missing: print("Missing required Hadoop/YARN tools: "+", ".join(missing),file=sys.stderr); return 2
    if os.environ.get("FIREWATCH_HDFS_URI"): os.environ.setdefault("HADOOP_HOME",os.environ.get("HADOOP_HOME",""))
    try:
        configure_java_home()
        version=command([bins["hadoop"],"version"]).stdout.splitlines()[0]
        framework=command([bins["hdfs"],"getconf","-confKey","mapreduce.framework.name"]).stdout.strip()
        if framework.lower()!="yarn": raise RuntimeError("mapreduce.framework.name must be yarn in mapred-site.xml; local mode is refused")
        default_fs=command([bins["hdfs"],"getconf","-confKey","fs.defaultFS"]).stdout.strip()
        requested_uri=os.environ.get("FIREWATCH_HDFS_URI","").strip()
        if requested_uri and default_fs!=requested_uri: raise RuntimeError(f"FIREWATCH_HDFS_URI ({requested_uri}) does not match Hadoop fs.defaultFS ({default_fs})")
        nodes=command([bins["yarn"],"node","-list","-all"]).stdout
        if "Total Nodes: 0" in nodes or "RUNNING" not in nodes.upper(): raise RuntimeError("YARN has no RUNNING worker nodes")
        build_jar(bins["mvn"],jar)
        if args.uploaded_files is None:
            upload=command([sys.executable,str(PROJECT/"scripts"/"upload_landing.py"),"--root",HDFS_ROOT],ROOT)
            up=json.loads(upload.stdout.splitlines()[-1])
        else:
            up={"files_uploaded":args.uploaded_files,"records_uploaded":args.uploaded_records}
    except (subprocess.CalledProcessError,RuntimeError,IndexError,json.JSONDecodeError) as e:
        detail=(getattr(e,"stderr",None) or getattr(e,"stdout",None) or str(e)).strip()
        print(f"YARN preflight/build/upload failed: {detail}",file=sys.stderr); return 2
    runid=os.environ.get("FIREWATCH_RUN_ID") or (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")+"-"+uuid.uuid4().hex[:8])
    started=datetime.now(timezone.utc).isoformat(); run={"run_id":runid,"status":"RUNNING","started_at":started,"completed_at":None,"hadoop_version":version,"input_path":f"{HDFS_ROOT}/landing/firms","uploaded_files":up["files_uploaded"],"uploaded_records":up["records_uploaded"],"jobs":{}}
    DATA.mkdir(parents=True,exist_ok=True); manifest=DATA/"run-manifest.json"
    doc=json.loads(manifest.read_text(encoding="utf-8")) if manifest.exists() else {"runs":[]}; doc.setdefault("runs",[]).append(run)
    def save():
        temp=manifest.with_suffix(".tmp"); temp.write_text(json.dumps(doc,indent=2),encoding="utf-8"); temp.replace(manifest)
    save(); ok=True
    for name in ("grid","satellite","hourly"):
        out=f"{HDFS_ROOT}/processed/hadoop/{name}/run={runid}"
        job={"status":"RUNNING","hdfs_output":out}; run["jobs"][name]=job; save()
        try:
            # The shaded jar declares FirewatchDriver as Main-Class. Let
            # RunJar already reads this main class from the manifest. When a
            # manifest entry exists it does not consume an explicit selector,
            # so that selector would be passed through as a fourth job arg.
            result=command([bins["yarn"],"jar",str(jar),name,f"{HDFS_ROOT}/landing/firms",out],ROOT)
            line=next(x.split("FIREWATCH_JOB_RESULT=",1)[1] for x in result.stdout.splitlines() if "FIREWATCH_JOB_RESULT=" in x)
            job.update(json.loads(line)); local=DATA/"runs"/runid/name; local.parent.mkdir(parents=True,exist_ok=True)
            command([bins["hdfs"],"dfs","-get",out,str(local)],ROOT); job["local_output"]=str(Path("runs")/runid/name).replace("\\","/")
        except (subprocess.CalledProcessError,StopIteration,json.JSONDecodeError) as e:
            ok=False; job["status"]="FAILED"; job["error"]=getattr(e,"stderr","")[-2000:] or str(e)
        save()
    first=run["jobs"].get("grid",{})
    for field in ("input_records","valid_records","invalid_records","invalid_coordinates","invalid_date_time","invalid_source","malformed_csv","invalid_frp","missing_confidence","high_confidence_records"):
        run[field]=first.get(field,0)
    run["output_records"]={name:job.get("output_records",0) for name,job in run["jobs"].items()}
    run["duration_seconds"]=round((datetime.now(timezone.utc)-datetime.fromisoformat(started)).total_seconds(),3)
    run["completed_at"]=datetime.now(timezone.utc).isoformat(); run["status"]="SUCCEEDED" if ok else "FAILED"; save()
    print(json.dumps(run,indent=2)); return 0 if ok else 1
if __name__=="__main__": raise SystemExit(main())
