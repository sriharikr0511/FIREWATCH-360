from __future__ import annotations
from typing import Any
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.metrics import JobMetrics, write_json_summary, write_parquet

def run(spark: Any, observations: Any, output: str) -> JobMetrics:
    root=f"{output}/persistent_hotspots"
    grid=(observations.groupBy("grid_latitude","grid_longitude","grid_cell_id").agg(F.count("*").alias("detection_count"),F.countDistinct("acq_date").alias("active_days"),F.avg("frp_mw").alias("average_frp_mw"),F.max("frp_mw").alias("maximum_frp_mw"),F.count("frp_mw").alias("valid_frp_count"),F.countDistinct("source").alias("satellite_source_count"),F.sum(F.when(F.col("daynight")=="D",1).otherwise(0)).alias("daytime_detections"),F.sum(F.when(F.col("daynight")=="N",1).otherwise(0)).alias("nighttime_detections")))
    rank=Window.orderBy(F.col("active_days").desc(),F.col("detection_count").desc(),F.col("average_frp_mw").desc_nulls_last(),F.col("grid_cell_id").asc())
    ranked=grid.withColumn("activity_rank",F.row_number().over(rank))
    top=ranked.filter(F.col("activity_rank")<=20).orderBy("activity_rank")
    metric=JobMetrics("persistent_hotspot_analysis")
    metric.outputs["grid_cells"]=write_parquet(ranked,f"{root}/grid_cells")
    metric.outputs["top20"]=write_parquet(top,f"{root}/top20")
    metric.output_record_count=sum(metric.outputs.values())
    metric.hotspot_count=metric.outputs["top20"]
    write_json_summary(top,f"{output}/_api/hotspots/top20",20)
    metric.status="SUCCEEDED"
    return metric
