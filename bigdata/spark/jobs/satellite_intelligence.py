from __future__ import annotations
from typing import Any
from pyspark.sql import functions as F
from common.metrics import JobMetrics, write_json_summary, write_parquet

def run(spark: Any, observations: Any, output: str) -> JobMetrics:
    root=f"{output}/satellite_intelligence"
    by_source=observations.groupBy("source").agg(F.count("*").alias("detection_count"),F.avg("frp_mw").alias("average_frp_mw"),F.max("frp_mw").alias("maximum_frp_mw"),F.sum(F.when(F.col("confidence")=="high",1).otherwise(0)).alias("high_confidence_detections"),F.sum(F.when(F.col("daynight")=="D",1).otherwise(0)).alias("daytime_detections"),F.sum(F.when(F.col("daynight")=="N",1).otherwise(0)).alias("nighttime_detections"))
    by_grid=observations.groupBy("source","grid_latitude","grid_longitude","grid_cell_id").agg(F.count("*").alias("detection_count"),F.avg("frp_mw").alias("average_frp_mw"))
    daily=observations.groupBy("source","acq_date").agg(F.count("*").alias("detection_count"),F.avg("frp_mw").alias("average_frp_mw"))
    metric=JobMetrics("satellite_intelligence")
    for key,df in (("by_source",by_source),("by_grid",by_grid),("daily_trends",daily)):
        metric.outputs[key]=write_parquet(df,f"{root}/{key}"); metric.output_record_count+=metric.outputs[key]
    write_json_summary(by_source.orderBy(F.col("detection_count").desc()),f"{output}/_api/satellites/by_source",20)
    write_json_summary(by_grid.orderBy(F.col("detection_count").desc()),f"{output}/_api/satellites/by_grid",100)
    write_json_summary(daily.orderBy("acq_date","source"),f"{output}/_api/satellites/daily",500)
    metric.status="SUCCEEDED"
    return metric
