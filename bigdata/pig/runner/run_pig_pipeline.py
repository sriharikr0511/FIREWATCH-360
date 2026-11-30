#!/usr/bin/env python3
"""Run the FIREWATCH Pig pipeline against HDFS in Hadoop MapReduce mode only."""
from __future__ import annotations
import json, os, shutil, subprocess, sys, tempfile, uuid
from datetime import datetime, timezone
from pathlib import Path
from collect_pig_metrics import count_rows, sum_column, hdfs

ROOT=Path(__file__).absolute().parents[3]
sys.path.insert(0,str(ROOT/"bigdata"))
from java_env import configure_java_home

PIG_ROOT=ROOT/"bigdata"/"pig"
DATA_ROOT=ROOT/"backend"/"data"/"pig"
MANIFEST=DATA_ROOT/"run-manifest.json"
HDFS_ROOT=os.environ.get("FIREWATCH_HDFS_ROOT","/firewatch").rstrip("/")
INPUT=os.environ.get("FIREWATCH_PIG_INPUT",f"{HDFS_ROOT}/landing/firms")
HEADERS=["id","latitude","longitude","brightness","scan","track","acq_date","acq_time","acquired_at","satellite","instrument","confidence","version","bright_ti5","frp","daynight","source","ingested_at"]
CLEAN_SCHEMA=["id","latitude","longitude","brightness","scan","track","acq_date","acq_time","acquired_at","satellite","instrument","confidence","version","bright_ti5","frp_mw","daynight","source","ingested_at"]
OUTPUTS={
 "clean_detections":("clean_detections",CLEAN_SCHEMA),
 "invalid_records":("invalid_records",["id","latitude","longitude","brightness","scan","track","acq_date","acq_time","acquired_at","satellite","instrument","confidence","version","bright_ti5","frp_raw","parsed_frp","daynight","source","ingested_at"]),
 "invalid_frp":("invalid_frp",["id","latitude","longitude","acq_date","acq_time","satellite","source","confidence","frp_raw"]),
 "duplicates":("duplicates",["id","duplicate_rows"]),
 "repeated_headers":("repeated_headers",HEADERS),
 "high_confidence_observations":("high_confidence/observations",CLEAN_SCHEMA),
 "confidence_by_satellite":("high_confidence/by_satellite",["source","total_detections","high_confidence_detections","high_confidence_percent"]),
 "confidence_by_date":("high_confidence/by_date",["acq_date","high_confidence_detections"]),
 "frp_by_band":("frp_distribution/by_band",["frp_band","detection_count","average_frp_mw","maximum_frp_mw"]),
 "frp_by_satellite":("frp_distribution/by_satellite",["source","frp_band","detection_count","average_frp_mw","maximum_frp_mw"]),
 "frp_by_date":("frp_distribution/by_date",["acq_date","frp_band","detection_count","average_frp_mw","maximum_frp_mw"]),
 "day_night_by_grid":("day_night/by_grid",["grid_latitude","grid_longitude","daynight","detection_count","average_frp_mw","maximum_frp_mw"]),
 "day_night_by_satellite":("day_night/by_satellite",["source","daynight","detection_count"]),
 "hotspots_top20":("high_intensity_hotspots/top20",["grid_latitude","grid_longitude","qualifying_detections","average_frp_mw","maximum_frp_mw","high_confidence_detections","satellite_source_count"]),
}

def save(doc:dict) -> None:
    DATA_ROOT.mkdir(parents=True,exist_ok=True)
    temp=MANIFEST.with_suffix(".tmp")
    temp.write_text(json.dumps(doc,indent=2),encoding="utf-8")
    temp.replace(MANIFEST)

def run(args:list[str],**kwargs):
    try:
        return subprocess.run(args,text=True,capture_output=True,check=True,**kwargs)
    except subprocess.CalledProcessError as exc:
        detail=(exc.stderr or exc.stdout or str(exc)).strip()
        raise RuntimeError(f"Command {args[0]} failed: {detail}") from exc

def legacy_collections_args(pig:str)->list[str]:
    """Hadoop 3.5 dropped commons-collections 3, which Pig's multi-query jobs still load.

    Pig ships the jar in a folder its launcher does not read, so put it on the
    client classpath and send it to the tasks.
    """
    home=Path(os.environ.get("PIG_HOME") or Path(pig).resolve().parents[1])
    jars=sorted((home/"lib"/"hadoop3-runtime").glob("commons-collections-3*.jar"))
    if not jars: return []
    os.environ["PIG_CLASSPATH"]=os.pathsep.join(filter(None,(str(jars[-1]),os.environ.get("PIG_CLASSPATH"))))
    return [f"-Dpig.additional.jars={jars[-1]}"]

def tail(path:Path, limit:int=5000)->str:
    try: return path.read_text(encoding="utf-8",errors="replace")[-limit:]
    except OSError: return ""

def hdfs_csv_files()->list[str]:
    listing=hdfs("-ls","-R",INPUT).stdout
    return [c[-1] for line in listing.splitlines() if (c:=line.split()) and len(c)>=8 and c[0].startswith("-") and c[-1].lower().endswith(".csv")]

def validate_input(files:list[str])->None:
    if not files: raise RuntimeError(f"No CSV input files found under HDFS {INPUT}")
    proc=subprocess.Popen([os.environ.get("HDFS_BIN","hdfs"),"dfs","-cat",files[0]],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    assert proc.stdout is not None
    first=proc.stdout.readline().decode("utf-8-sig",errors="replace").rstrip("\r\n")
    for _ in proc.stdout: pass
    _,err=proc.communicate()
    if proc.returncode: raise RuntimeError(f"Cannot inspect HDFS input header: {err.decode(errors='replace')}")
    import csv
    header=next(csv.reader([first])) if first else []
    if header!=HEADERS:
        raise RuntimeError(f"Expected normalized FIREWATCH landing schema {HEADERS}; found {header}. Raw NASA snapshots use a different schema and are not the configured landing input.")

def main()->int:
    now=datetime.now(timezone.utc)
    run_id=os.environ.get("FIREWATCH_RUN_ID") or (now.strftime("%Y%m%dT%H%M%SZ")+"-"+uuid.uuid4().hex[:8])
    output=f"{HDFS_ROOT}/processed/pig/run_id={run_id}"
    run_info={"run_id":run_id,"job_name":"firewatch-pig-pipeline","execution_mode":"MAPREDUCE","pig_version":None,"hadoop_version":None,"input_hdfs_path":INPUT,"output_hdfs_path":output,"clean_output_schema":CLEAN_SCHEMA,"clean_output_format":"headerless PigStorage comma-delimited CSV","start_time":now.isoformat(),"completion_time":None,"duration_seconds":None,"execution_status":"RUNNING","input_record_count":None,"valid_record_count":None,"invalid_record_count":None,"high_confidence_count":None,"frp_output_record_count":None,"day_night_output_record_count":None,"hotspot_output_record_count":None,"outputs":{},"operations":{},"error_message":None}
    doc=json.loads(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.exists() else {"runs":[]}
    doc.setdefault("runs",[]).append(run_info); save(doc)
    log=DATA_ROOT/"logs"/f"{run_id}.log"; log.parent.mkdir(parents=True,exist_ok=True)
    try:
        configure_java_home()
        required=("java","pig","hadoop","hdfs","yarn")
        missing=[tool for tool in required if not shutil.which(tool)]
        if missing: raise RuntimeError("Missing required Hadoop/Pig executables: "+", ".join(missing))
        framework=run([shutil.which("hdfs"),"getconf","-confKey","mapreduce.framework.name"]).stdout.strip()
        if framework.lower()!="yarn": raise RuntimeError("mapreduce.framework.name must be yarn; Pig local mode is refused")
        fs_uri=run([shutil.which("hdfs"),"getconf","-confKey","fs.defaultFS"]).stdout.strip()
        requested=os.environ.get("FIREWATCH_HDFS_URI","").strip()
        if requested and fs_uri!=requested: raise RuntimeError(f"FIREWATCH_HDFS_URI ({requested}) does not match Hadoop fs.defaultFS ({fs_uri})")
        nodes=run([shutil.which("yarn"),"node","-list","-all"]).stdout
        if "Total Nodes: 0" in nodes or "RUNNING" not in nodes.upper(): raise RuntimeError("YARN has no RUNNING worker nodes")
        pig_version=run([shutil.which("pig"),"-version"])
        version_lines=(pig_version.stdout+pig_version.stderr).strip().splitlines()
        run_info["pig_version"]=next((line for line in version_lines if "Apache Pig version" in line),version_lines[0] if version_lines else "unavailable")
        run_info["hadoop_version"]=run([shutil.which("hadoop"),"version"]).stdout.splitlines()[0]
        files=hdfs_csv_files(); validate_input(files)
        try: hdfs("-test","-e",output)
        except subprocess.CalledProcessError: pass
        else: raise RuntimeError(f"Refusing to overwrite existing HDFS output path {output}")
        # -logfile keeps Pig's crash reports out of the source folder.
        command=[shutil.which("pig"),*legacy_collections_args(shutil.which("pig")),"-x","mapreduce","-logfile",str(log.with_suffix(".error.log")),"-param",f"INPUT={INPUT}","-param",f"OUTPUT={output}","-f","scripts/firewatch_pipeline.pig"]
        with log.open("w",encoding="utf-8") as stream:
            proc=subprocess.run(command,cwd=PIG_ROOT,text=True,stdout=stream,stderr=subprocess.STDOUT)
        if proc.returncode: raise RuntimeError(f"Pig exited with status {proc.returncode}: {tail(log)}")
        hdfs_outputs={key:f"{output}/{rel}" for key,(rel,_) in OUTPUTS.items()}
        local_root=DATA_ROOT/"runs"/run_id
        # Fetch the whole output tree once and inspect it locally: a separate
        # `hdfs` call (one JVM each) per directory added minutes to every run.
        with tempfile.TemporaryDirectory() as scratch:
            fetched=Path(scratch)/"output"
            hdfs("-get",output,str(fetched))
            # Empty analyses may have zero rows; every STORE directory must still exist.
            absent=[rel for rel,_ in OUTPUTS.values() if not (fetched/rel).is_dir()]
            if absent: raise RuntimeError("Pig did not create output directories: "+", ".join(absent))
            counts={key:count_rows(fetched/rel) for key,(rel,_) in OUTPUTS.items()}
            dups=sum_column(fetched/OUTPUTS["duplicates"][0],1)
            for key in ("confidence_by_satellite","confidence_by_date","frp_by_band","frp_by_satellite","frp_by_date","day_night_by_grid","day_night_by_satellite","hotspots_top20"):
                rel,_=OUTPUTS[key]; shutil.copytree(fetched/rel,local_root/rel)
                run_info["outputs"][key]={"hdfs_path":hdfs_outputs[key],"local_path":str(Path("runs")/run_id/rel).replace("\\","/"),"record_count":counts[key],"schema":OUTPUTS[key][1]}
        clean,invalid=counts["clean_detections"],counts["invalid_records"]
        run_info.update({"input_record_count":clean+invalid+dups,"valid_record_count":clean,"invalid_record_count":invalid,"duplicate_record_count":dups,"repeated_header_count":counts["repeated_headers"],"invalid_frp_count":counts["invalid_frp"],"high_confidence_count":counts["high_confidence_observations"],"frp_output_record_count":counts["frp_by_band"],"day_night_output_record_count":counts["day_night_by_grid"],"hotspot_output_record_count":counts["hotspots_top20"]})
        for op in ("data_cleaning","high_confidence_analysis","frp_distribution","day_night_analysis","high_intensity_hotspots"): run_info["operations"][op]={"status":"SUCCEEDED"}
        # `latest` is a replaceable convenience view; immutable run_id outputs remain untouched.
        latest=f"{HDFS_ROOT}/processed/pig/latest"
        hdfs("-rm","-r","-f",latest)
        hdfs("-mkdir","-p",latest)
        hdfs("-cp","-p",hdfs_outputs["clean_detections"],f"{latest}/clean_detections")
        pointer=DATA_ROOT/"latest-successful-run.json"; pointer.write_text(json.dumps({"run_id":run_id,"hdfs_output_path":output},indent=2),encoding="utf-8")
        hdfs("-put","-f",str(pointer),f"{HDFS_ROOT}/processed/pig/latest-successful-run.json")
        doc["latest_successful_run_id"]=run_id
        run_info["execution_status"]="SUCCEEDED"
    except Exception as exc:
        run_info["execution_status"]="FAILED"
        run_info["error_message"]=str(exc)[-5000:]
        if log.exists() and not run_info["error_message"]: run_info["error_message"]=tail(log)
    finally:
        finished=datetime.now(timezone.utc)
        run_info["completion_time"]=finished.isoformat()
        run_info["duration_seconds"]=round((finished-now).total_seconds(),3)
        save(doc)
    print(json.dumps(run_info,indent=2))
    return 0 if run_info["execution_status"]=="SUCCEEDED" else 1

if __name__=="__main__": raise SystemExit(main())
