#!/usr/bin/env python3
"""Preflight, submit and account for YARN (or explicitly allowed local) Spark runs."""
from __future__ import annotations
import argparse, csv, json, os, re, shutil, subprocess, sys, uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT=Path(__file__).absolute().parents[3]
sys.path.insert(0,str(ROOT/"bigdata"))
from java_env import configure_java_home

SPARK_ROOT=ROOT/"bigdata"/"spark"
DATA_ROOT=ROOT/"backend"/"data"/"spark"
MANIFEST=Path(os.environ.get("FIREWATCH_SPARK_MANIFEST",str(DATA_ROOT/"run-manifest.json"))).resolve()
PIG_MANIFEST=Path(os.environ.get("FIREWATCH_PIG_RUN_MANIFEST",str(ROOT/"backend"/"data"/"pig"/"run-manifest.json"))).resolve()
PIG_COLUMNS=("id","latitude","longitude","brightness","scan","track","acq_date","acq_time","acquired_at","satellite","instrument","confidence","version","bright_ti5","frp_mw","daynight","source","ingested_at")
OUTPUT_DIRS={"temporal/hourly":("temporal","hourly"),"temporal/daily":("temporal","daily"),"temporal/day_night":("temporal","day_night"),"temporal/satellite_daily":("temporal","satellite_daily"),"persistent_hotspots/grid_cells":("persistent_hotspots","grid_cells"),"persistent_hotspots/top20":("persistent_hotspots","top20"),"anomalies/daily_grid_status":("anomalies","daily_grid_status"),"anomalies/unusual_activity":("anomalies","unusual_activity"),"satellite_intelligence/by_source":("satellite_intelligence","by_source"),"satellite_intelligence/by_grid":("satellite_intelligence","by_grid"),"satellite_intelligence/daily_trends":("satellite_intelligence","daily_trends"),"activity_classification/grid_cells":("activity_classification","grid_cells"),"activity_classification/distribution":("activity_classification","distribution")}
sys.path.insert(0,str(SPARK_ROOT))
from common.manifest import validate_run_manifest

def atomic_save(doc:dict)->None:
    DATA_ROOT.mkdir(parents=True,exist_ok=True)
    tmp=MANIFEST.with_suffix(".tmp"); tmp.write_text(json.dumps(doc,indent=2),encoding="utf-8"); tmp.replace(MANIFEST)

def command(args:list[str], timeout:int=20)->subprocess.CompletedProcess:
    return subprocess.run(args,check=True,capture_output=True,text=True,timeout=timeout)

def resolve_pig_input()->tuple[str,str,dict|None]:
    if os.environ.get("FIREWATCH_PIG_INPUT"):
        return os.environ["FIREWATCH_PIG_INPUT"],"explicit HDFS override",None
    if PIG_MANIFEST.is_file():
        obj=json.loads(PIG_MANIFEST.read_text(encoding="utf-8"))
        for run in reversed(obj.get("runs",[])):
            if run.get("execution_status")=="SUCCEEDED" and run.get("output_hdfs_path"):
                schema=run.get("clean_output_schema")
                if schema and tuple(schema)!=PIG_COLUMNS: raise RuntimeError("Latest successful Pig manifest has a clean schema incompatible with this Spark reader")
                fmt=run.get("clean_output_format","").lower()
                if fmt and "headerless" not in fmt: raise RuntimeError("Pig clean output is not documented as headerless CSV")
                return f"{run['output_hdfs_path'].rstrip('/')}/clean_detections",f"Pig run {run.get('run_id','unknown')} from manifest",run
    marker=f"{os.environ.get('FIREWATCH_HDFS_ROOT','/firewatch').rstrip('/')}/processed/pig/latest-successful-run.json"
    marker_text=command([shutil.which("hdfs") or "hdfs","dfs","-cat",marker]).stdout
    data=json.loads(marker_text)
    path=data.get("hdfs_output_path")
    if not path: raise RuntimeError("Pig latest-successful-run marker has no output_hdfs_path")
    return f"{path.rstrip('/')}/clean_detections","HDFS latest-successful-run marker",data

def list_part_files(path:str)->list[str]:
    output=command([shutil.which("hdfs") or "hdfs","dfs","-ls",path],timeout=60).stdout
    return [cols[-1] for line in output.splitlines() if len(cols:=line.split())>=8 and cols[0].startswith("-") and cols[-1].rsplit("/",1)[-1].startswith("part-")]

def validate_pig_input(path:str)->int:
    parts=list_part_files(path)
    if not parts: raise RuntimeError(f"No Pig part files found at {path}")
    # All parts come from one STORE statement, so one non-empty part proves the
    # layout; Spark itself rejects malformed rows. Reading every part in full
    # cost one JVM and a complete download per file.
    for part in parts:
        proc=subprocess.Popen([shutil.which("hdfs") or "hdfs","dfs","-cat",part],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        assert proc.stdout is not None
        first=proc.stdout.readline().decode("utf-8",errors="replace").rstrip("\r\n")
        if not first:
            _,err=proc.communicate()
            if proc.returncode: raise RuntimeError(f"Could not read Pig output file {part}: {err.decode(errors='replace')}")
            continue
        proc.kill(); proc.communicate()
        row=next(csv.reader([first]))
        if len(row)!=len(PIG_COLUMNS) or row[0].strip().lower()=="id":
            raise RuntimeError(f"Pig output {part} does not match the {len(PIG_COLUMNS)}-field headerless CSV contract ({len(row)} fields observed)")
        break
    return len(parts)

def yarn_confs()->list[str]:
    """Executor sizing for the single-node cluster set up by scripts/tune-cluster.sh.

    Spark's defaults (two 1 GB executors, 200 shuffle partitions) either never
    get scheduled on a small node or spend most of their time on empty tasks.
    """
    settings={
        "spark.driver.memory":os.environ.get("FIREWATCH_SPARK_DRIVER_MEMORY","1g"),
        "spark.executor.memory":os.environ.get("FIREWATCH_SPARK_EXECUTOR_MEMORY","768m"),
        "spark.executor.instances":os.environ.get("FIREWATCH_SPARK_EXECUTORS","1"),
        "spark.executor.cores":os.environ.get("FIREWATCH_SPARK_EXECUTOR_CORES","2"),
        "spark.yarn.am.memory":"512m",
        "spark.dynamicAllocation.enabled":"false",
        "spark.sql.shuffle.partitions":os.environ.get("FIREWATCH_SPARK_SHUFFLE_PARTITIONS","8"),
    }
    # Without an archive every submit uploads several hundred MB of Spark jars.
    archive=os.environ.get("FIREWATCH_SPARK_YARN_ARCHIVE",f"{os.environ.get('FIREWATCH_HDFS_ROOT','/firewatch').rstrip('/')}/spark/spark-jars-4.3.0.zip")
    try:
        command([shutil.which("hdfs") or "hdfs","dfs","-test","-e",archive])
        settings["spark.yarn.archive"]="hdfs://"+archive if archive.startswith("/") else archive
    except subprocess.CalledProcessError: pass
    return [part for key,value in settings.items() for part in ("--conf",f"{key}={value}")]

def main(argv:list[str]|None=None)->int:
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--master",default="yarn"); p.add_argument("--allow-local",action="store_true")
    p.add_argument("--hdfs-input"); p.add_argument("--hdfs-output",default=os.environ.get("FIREWATCH_SPARK_OUTPUT","/firewatch/processed/spark"))
    p.add_argument("--run-id"); p.add_argument("--start-date"); p.add_argument("--end-date")
    p.add_argument("--grid-resolution",type=float,default=float(os.environ.get("FIREWATCH_SPARK_GRID_RESOLUTION","1.0")))
    p.add_argument("--min-anomaly-count",type=int,default=int(os.environ.get("FIREWATCH_SPARK_MIN_ANOMALY_COUNT","5")))
    p.add_argument("--max-history-days",type=int,default=730); p.add_argument("--partitions",type=int,default=0)
    args=p.parse_args(argv)
    now=datetime.now(timezone.utc); run_id=args.run_id or now.strftime("%Y%m%dT%H%M%SZ")+"-"+uuid.uuid4().hex[:8]
    local_mode=args.master.startswith("local")
    run={"run_id":run_id,"job_name":"firewatch-pyspark-pipeline","spark_version":None,"hadoop_version":None,"execution_mode":"LOCAL DEVELOPMENT EXECUTION" if local_mode else "YARN DISTRIBUTED EXECUTION","spark_application_id":None,"spark_master":args.master,"input_hdfs_path":args.hdfs_input,"pig_input_resolution":None,"output_hdfs_path":f"{args.hdfs_output.rstrip('/')}/run_id={run_id}","start_time":now.isoformat(),"completion_time":None,"duration_seconds":None,"execution_status":"RUNNING","input_record_count":None,"valid_record_count":None,"invalid_record_count":None,"invalid_coordinate_count":None,"missing_frp_count":None,"missing_confidence_count":None,"duplicate_record_count":None,"output_record_count":None,"hotspot_count":None,"anomaly_count":None,"jobs_completed":0,"jobs_failed":0,"jobs":{},"error_message":None,"api_local_path":None}
    doc=json.loads(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.exists() else {"runs":[]}; doc.setdefault("runs",[]).append(run); atomic_save(doc)
    log=DATA_ROOT/"logs"/f"{run_id}.log"; log.parent.mkdir(parents=True,exist_ok=True)
    try:
        configure_java_home()
        if sys.version_info<(3,11): raise RuntimeError("PySpark 4.3 requires Python 3.11 or later")
        if local_mode and not args.allow_local: raise RuntimeError("Local execution is refused unless --allow-local is passed explicitly")
        if not local_mode and args.master!="yarn": raise RuntimeError("Only YARN distributed mode or explicit local development mode is supported")
        tools={n:shutil.which(n) for n in ("java","hadoop","hdfs","spark-submit")}
        missing=[n for n,v in tools.items() if not v]
        if missing: raise RuntimeError("Missing required executables: "+", ".join(missing))
        java_text=command([tools["java"],"-version"]).stderr
        match=re.search(r'version "(\d+)',java_text)
        java_major=int(match.group(1)) if match else 0
        if java_major not in (17,21,25): raise RuntimeError(f"Spark 4.3.0 supports Java 17/21/25; found Java {java_major or 'unknown'}")
        hadoop_output=command([tools["hadoop"],"version"]).stdout
        hadoop_match=re.search(r"Hadoop\s+(\d+)\.(\d+)\.(\d+)",hadoop_output)
        if not hadoop_match: raise RuntimeError("Could not determine the installed Hadoop version")
        hadoop_version=".".join(hadoop_match.groups()); run["hadoop_version"]=hadoop_version
        if tuple(map(int,hadoop_match.groups()))<(3,5,0): raise RuntimeError(f"PySpark 4.3.0 build targets Hadoop 3.5+; installed Hadoop is {hadoop_version}")
        fs_default=command([tools["hdfs"],"getconf","-confKey","fs.defaultFS"]).stdout.strip()
        requested_uri=os.environ.get("FIREWATCH_HDFS_URI","").strip()
        if requested_uri and requested_uri!=fs_default: raise RuntimeError(f"FIREWATCH_HDFS_URI ({requested_uri}) differs from fs.defaultFS ({fs_default})")
        if not local_mode:
            framework=command([tools["hdfs"],"getconf","-confKey","mapreduce.framework.name"]).stdout.strip()
            if framework.lower()!="yarn": raise RuntimeError("Hadoop mapreduce.framework.name must be yarn for distributed Spark")
            nodes=command([shutil.which("yarn") or "yarn","node","-list","-all"]).stdout
            if "Total Nodes: 0" in nodes or "RUNNING" not in nodes.upper(): raise RuntimeError("YARN has no RUNNING worker nodes")
        hdfs_root=os.environ.get("FIREWATCH_HDFS_ROOT","/firewatch")
        command([tools["hdfs"],"dfs","-test","-d",hdfs_root])
        spark_version_result=command([tools["spark-submit"],"--version"])
        spark_output=spark_version_result.stdout+spark_version_result.stderr
        spark_match=re.search(r"version\s+(\d+\.\d+\.\d+)",spark_output,re.I)
        spark_version=spark_match.group(1) if spark_match else None
        if spark_version!="4.3.0": raise RuntimeError(f"This project pins PySpark/Spark 4.3.0; found {spark_version or 'unknown'}")
        run["spark_version"]=spark_version
        input_path=args.hdfs_input
        if not input_path:
            input_path,pig_resolution,pig_run=resolve_pig_input(); run["pig_input_resolution"]=pig_resolution
            run["pig_source_run_id"]=(pig_run or {}).get("run_id")
            run["pig_quality_metrics"]={key:(pig_run or {}).get(key) for key in ("input_record_count","valid_record_count","invalid_record_count","invalid_frp_count","high_confidence_count","duplicate_record_count","repeated_header_count")}
        run["input_hdfs_path"]=input_path
        command([tools["hdfs"],"dfs","-test","-d",input_path])
        run["input_part_file_count"]=validate_pig_input(input_path)
        try: command([tools["hdfs"],"dfs","-test","-e",run["output_hdfs_path"]])
        except subprocess.CalledProcessError: pass
        else: raise RuntimeError(f"Refusing to overwrite existing HDFS output {run['output_hdfs_path']}")
        if args.start_date: datetime.strptime(args.start_date,"%Y-%m-%d")
        if args.end_date: datetime.strptime(args.end_date,"%Y-%m-%d")
        if args.start_date and args.end_date and args.start_date>args.end_date: raise RuntimeError("start date must not be later than end date")
        if args.grid_resolution<=0 or args.min_anomaly_count<1 or args.max_history_days<7 or args.partitions<0: raise RuntimeError("Invalid grid, anomaly or partition configuration")
        result_file=DATA_ROOT/"driver-results"/f"{run_id}.json"; result_file.parent.mkdir(parents=True,exist_ok=True)
        script=SPARK_ROOT/"jobs"/"run_spark_pipeline.py"
        submit=[tools["spark-submit"],"--master",args.master]
        if args.master=="yarn": submit += ["--deploy-mode","client",*yarn_confs()]
        submit += ["--conf","spark.sql.session.timeZone=UTC","--conf","spark.sql.adaptive.enabled=true",str(script),"--run-id",run_id,"--input-path",input_path,"--output-path",run["output_hdfs_path"],"--result-file",str(result_file),"--master",args.master,"--hadoop-version",hadoop_version,"--grid-resolution",str(args.grid_resolution),"--min-anomaly-count",str(args.min_anomaly_count),"--max-history-days",str(args.max_history_days),"--partitions",str(args.partitions)]
        if args.start_date: submit += ["--start-date",args.start_date]
        if args.end_date: submit += ["--end-date",args.end_date]
        with log.open("w",encoding="utf-8") as stream: completed=subprocess.run(submit,cwd=ROOT,stdout=stream,stderr=subprocess.STDOUT,text=True)
        driver_result=json.loads(result_file.read_text(encoding="utf-8")) if result_file.exists() else {}
        run.update({k:v for k,v in driver_result.items() if k!="run_id"})
        if completed.returncode or driver_result.get("execution_status")!="SUCCEEDED":
            raise RuntimeError(driver_result.get("error_message") or f"spark-submit failed ({completed.returncode}): {log.read_text(encoding='utf-8',errors='replace')[-4000:]}")
        # One recursive listing covers every output directory.
        listing=command([tools["hdfs"],"dfs","-ls","-R",run["output_hdfs_path"]],timeout=120).stdout
        entries=[cols[-1] for line in listing.splitlines() if len(cols:=line.split())>=8]
        for rel,(job_key,output_key) in OUTPUT_DIRS.items():
            path=f"{run['output_hdfs_path']}/{rel}"
            names=[entry.split(f"/{rel}/",1)[1] for entry in entries if f"/{rel}/" in entry]
            if not names: raise RuntimeError(f"Spark output directory is missing or empty: {path}")
            expected=int(driver_result["jobs"][job_key]["outputs"][output_key])
            if expected>0 and not any(name.startswith("part-") for name in names): raise RuntimeError(f"Spark output has no Parquet part files: {path}")
            if expected==0 and "_SUCCESS" not in names: raise RuntimeError(f"Spark output is not marked complete: {path}")
        api_path=f"{run['output_hdfs_path']}/_api"
        local_api=DATA_ROOT/"runs"/run_id/"api"; local_api.parent.mkdir(parents=True,exist_ok=True)
        # A few small files, but starting the Hadoop client alone can pass 20 s on a busy machine.
        command([tools["hdfs"],"dfs","-get",api_path,str(local_api)],timeout=120)
        run["api_local_path"]=str(Path("runs")/run_id/"api").replace("\\","/")
        run["execution_status"]="SUCCEEDED"
    except Exception as exc:
        run["execution_status"]="FAILED"
        run["error_message"]=str(exc)[-5000:]
        run["jobs_failed"]=max(1,int(run.get("jobs_failed") or 0))
    finally:
        end=datetime.now(timezone.utc); run["completion_time"]=end.isoformat(); run["duration_seconds"]=round((end-now).total_seconds(),3)
        if run["execution_status"]=="SUCCEEDED":
            try: validate_run_manifest(run)
            except (TypeError,ValueError) as exc:
                run["execution_status"]="FAILED"; run["error_message"]=f"Manifest validation failed: {exc}"; run["jobs_failed"]=max(1,int(run.get("jobs_failed") or 0))
        doc["latest_successful_run_id"]=next((x["run_id"] for x in reversed(doc["runs"]) if x.get("execution_status")=="SUCCEEDED"),None)
        atomic_save(doc)
    print(json.dumps(run,indent=2,default=str))
    return 0 if run["execution_status"]=="SUCCEEDED" else 1

if __name__=="__main__": raise SystemExit(main())
