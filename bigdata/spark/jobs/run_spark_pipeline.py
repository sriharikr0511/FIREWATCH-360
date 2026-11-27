#!/usr/bin/env python3
"""Spark driver: execute the five distributed FIREWATCH DataFrame jobs."""
from __future__ import annotations
import argparse, json
from datetime import date
from pathlib import Path
import sys
from typing import Any
from pyspark import StorageLevel

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common.metrics import JobMetrics
from common.spark_session import create_spark_session
from common.transformations import prepare_observations
from jobs import fire_activity_classification, fire_anomaly_detection, fire_hotspot_analysis, fire_temporal_analysis, satellite_intelligence

def build_parser() -> argparse.ArgumentParser:
    p=argparse.ArgumentParser()
    p.add_argument("--run-id",required=True); p.add_argument("--input-path",required=True); p.add_argument("--output-path",required=True)
    p.add_argument("--result-file",required=True); p.add_argument("--master",default="yarn")
    p.add_argument("--hadoop-version",default="unknown"); p.add_argument("--grid-resolution",type=float,default=1.0)
    p.add_argument("--partitions",type=int,default=0); p.add_argument("--min-anomaly-count",type=int,default=5)
    p.add_argument("--max-history-days",type=int,default=730); p.add_argument("--start-date"); p.add_argument("--end-date")
    return p

def main(argv:list[str]|None=None)->int:
    args=build_parser().parse_args(argv)
    if args.start_date: date.fromisoformat(args.start_date)
    if args.end_date: date.fromisoformat(args.end_date)
    if args.start_date and args.end_date and args.start_date>args.end_date: raise ValueError("start date must not be later than end date")
    if args.grid_resolution<=0 or args.partitions<0 or args.min_anomaly_count<1 or args.max_history_days<7:
        raise ValueError("grid resolution, partitions, anomaly threshold, or history range is invalid")
    spark=create_spark_session("FIREWATCH-360-PySpark-"+args.run_id,args.master)
    result:dict[str,Any]={"run_id":args.run_id,"spark_version":spark.version,"hadoop_version":args.hadoop_version,"spark_application_id":spark.sparkContext.applicationId,"spark_master":args.master,"execution_mode":"YARN DISTRIBUTED EXECUTION" if args.master=="yarn" else "LOCAL DEVELOPMENT EXECUTION","input_hdfs_path":args.input_path,"output_hdfs_path":args.output_path,"jobs":{},"jobs_completed":0,"jobs_failed":0}
    try:
        prepared=prepare_observations(spark,args.input_path,args.grid_resolution,args.partitions)
        result.update(prepared.metrics.as_dict())
        selected=prepared.observations
        if args.start_date: selected=selected.filter(selected.acq_date>=args.start_date)
        if args.end_date: selected=selected.filter(selected.acq_date<=args.end_date)
        # Every analytics job reads the same cleaned/deduplicated observations.
        # Materialize once so Spark does not repeat CSV parsing, casts and the
        # deduplication window for each downstream job.
        selected=selected.persist(StorageLevel.MEMORY_AND_DISK)
        result["analysis_record_count"]=int(selected.count())
        jobs=[
            ("temporal",lambda:fire_temporal_analysis.run(spark,selected,args.output_path)),
            ("persistent_hotspots",lambda:fire_hotspot_analysis.run(spark,selected,args.output_path)),
            ("anomalies",lambda:fire_anomaly_detection.run(spark,selected,args.output_path,args.min_anomaly_count,args.max_history_days)),
            ("satellite_intelligence",lambda:satellite_intelligence.run(spark,selected,args.output_path)),
            ("activity_classification",lambda:fire_activity_classification.run(spark,selected,args.output_path)),
        ]
        metrics:list[JobMetrics]=[]
        for key,job in jobs:
            jm=job(); metrics.append(jm); result["jobs"][key]=jm.as_dict(); result["jobs_completed"]+=1
        result["jobs_failed"]=0
        result["output_record_count"]=sum(j.output_record_count for j in metrics)
        result["hotspot_count"]=next(j.hotspot_count for j in metrics if j.name=="persistent_hotspot_analysis")
        result["anomaly_count"]=next(j.anomaly_count for j in metrics if j.name=="fire_activity_anomaly_detection")
        result["execution_status"]="SUCCEEDED"
        return 0
    except Exception as exc:
        failed_key=next((k for k in ("temporal","persistent_hotspots","anomalies","satellite_intelligence","activity_classification") if k not in result["jobs"]),"pipeline")
        result["jobs"][failed_key]={"status":"FAILED","error_message":str(exc)[-4000:]}
        result["jobs_failed"]+=1
        result["execution_status"]="FAILED"
        result["error_message"]=str(exc)[-4000:]
        return 1
    finally:
        if "selected" in locals(): selected.unpersist()
        Path(args.result_file).parent.mkdir(parents=True,exist_ok=True)
        temp=Path(args.result_file).with_suffix(".tmp")
        temp.write_text(json.dumps(result,default=str,indent=2),encoding="utf-8"); temp.replace(args.result_file)
        spark.stop()

if __name__=="__main__": raise SystemExit(main())
