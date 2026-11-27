from __future__ import annotations
from typing import Any

REQUIRED_RUN_FIELDS=("run_id","spark_version","hadoop_version","execution_mode","spark_application_id","spark_master","input_hdfs_path","output_hdfs_path","start_time","completion_time","duration_seconds","input_record_count","valid_record_count","invalid_record_count","duplicate_record_count","output_record_count","hotspot_count","anomaly_count","jobs_completed","jobs_failed","execution_status")
SUCCESS_MODE_LABELS={"YARN DISTRIBUTED EXECUTION","LOCAL DEVELOPMENT EXECUTION"}

def validate_run_manifest(run:dict[str,Any])->None:
    missing=[key for key in REQUIRED_RUN_FIELDS if key not in run]
    if missing: raise ValueError("Spark run manifest is missing fields: "+", ".join(missing))
    if run["execution_status"] not in {"RUNNING","SUCCEEDED","FAILED"}: raise ValueError("Invalid Spark execution_status")
    if run["execution_status"]=="SUCCEEDED":
        if run["execution_mode"] not in SUCCESS_MODE_LABELS: raise ValueError("Successful Spark manifest must label its actual execution mode")
        if int(run["jobs_completed"])!=5 or int(run["jobs_failed"])!=0: raise ValueError("A successful Spark run must complete all five jobs")
        for field in ("input_record_count","valid_record_count","invalid_record_count","duplicate_record_count","output_record_count","hotspot_count","anomaly_count","duration_seconds"):
            if run[field] is None or float(run[field])<0: raise ValueError(f"Successful Spark manifest has unavailable/negative metric: {field}")
        if run["execution_mode"]=="YARN DISTRIBUTED EXECUTION" and not run["spark_application_id"]:
            raise ValueError("Distributed Spark run requires the actual YARN application ID")
