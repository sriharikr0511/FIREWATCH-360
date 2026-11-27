from __future__ import annotations
from typing import Any
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.metrics import JobMetrics, write_json_summary, write_parquet

def run(spark: Any, observations: Any, output: str) -> JobMetrics:
    root=f"{output}/activity_classification"
    features=observations.groupBy("grid_latitude","grid_longitude","grid_cell_id").agg(F.count("*").alias("detection_count"),F.countDistinct("acq_date").alias("active_days"),F.avg("frp_mw").alias("average_frp_mw"),F.max("frp_mw").alias("maximum_frp_mw"))
    order=Window.orderBy(F.col("active_days"),F.col("detection_count"),F.coalesce("average_frp_mw",F.lit(0.0)),F.coalesce("maximum_frp_mw",F.lit(0.0)),F.col("grid_cell_id"))
    classified=features.withColumn("relative_activity_percentile",F.percent_rank().over(order))
    bounds=classified.agg(F.min("relative_activity_percentile").alias("lo"),F.max("relative_activity_percentile").alias("hi")).first()
    if bounds and bounds.lo==bounds.hi:
        category=F.lit("MODERATE ACTIVITY")
    else:
        category=F.when(F.col("relative_activity_percentile")<F.lit(1/3),"LOW ACTIVITY").when(F.col("relative_activity_percentile")<F.lit(2/3),"MODERATE ACTIVITY").otherwise("HIGH ACTIVITY")
    classified=classified.withColumn("activity_category",category)
    distribution=classified.groupBy("activity_category").agg(F.count("*").alias("grid_cell_count")).orderBy("activity_category")
    metric=JobMetrics("fire_activity_classification")
    metric.outputs["grid_cells"]=write_parquet(classified,f"{root}/grid_cells")
    metric.outputs["distribution"]=write_parquet(distribution,f"{root}/distribution")
    metric.output_record_count=sum(metric.outputs.values())
    write_json_summary(classified.orderBy(F.col("relative_activity_percentile").desc(),F.col("grid_cell_id")).limit(500),f"{output}/_api/classification/cells",500)
    write_json_summary(distribution,f"{output}/_api/classification/distribution",10)
    metric.status="SUCCEEDED"
    return metric
