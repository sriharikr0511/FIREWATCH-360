from __future__ import annotations
from typing import Any
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.metrics import JobMetrics, write_json_summary, write_parquet

def run(spark: Any, observations: Any, output: str) -> JobMetrics:
    root=f"{output}/temporal"
    hourly=(observations.groupBy("acq_date","utc_hour").agg(F.count("*").alias("detection_count"),F.avg("frp_mw").alias("average_frp_mw"),F.max("frp_mw").alias("maximum_frp_mw"),F.sum(F.when(F.col("confidence")=="high",1).otherwise(0)).alias("high_confidence_detections")).orderBy("acq_date","utc_hour"))
    daily=(observations.groupBy("acq_date").agg(F.count("*").alias("detection_count"),F.avg("frp_mw").alias("average_frp_mw"),F.max("frp_mw").alias("maximum_frp_mw"),F.countDistinct("grid_cell_id").alias("active_grid_cells")).orderBy("acq_date"))
    daynight=observations.groupBy("daynight").agg(F.count("*").alias("detection_count"),F.avg("frp_mw").alias("average_frp_mw")).orderBy("daynight")
    by_satellite=observations.groupBy("source","acq_date").agg(F.count("*").alias("detection_count"),F.avg("frp_mw").alias("average_frp_mw")).orderBy("acq_date","source")
    outputs={"hourly":hourly,"daily":daily,"day_night":daynight,"satellite_daily":by_satellite}
    metric=JobMetrics("temporal_fire_intelligence")
    for name,df in outputs.items():
        metric.outputs[name]=write_parquet(df,f"{root}/{name}")
        metric.output_record_count+=metric.outputs[name]
        write_json_summary(df,f"{output}/_api/temporal/{name}",1000)
    metric.status="SUCCEEDED"
    return metric
