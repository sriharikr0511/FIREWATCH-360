from __future__ import annotations
from datetime import date
from typing import Any
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.metrics import JobMetrics, write_json_summary, write_parquet
from common.schemas import ANOMALY_BASELINE_DAYS, ANOMALY_SIGMA

def run(spark: Any, observations: Any, output: str, minimum_count: int = 5, max_history_days: int = 730) -> JobMetrics:
    root=f"{output}/anomalies"
    daily=observations.groupBy("grid_latitude","grid_longitude","grid_cell_id","acq_date").agg(F.count("*").alias("current_count"))
    bounds=daily.agg(F.min("acq_date").alias("first_date"),F.max("acq_date").alias("last_date")).first()
    metric=JobMetrics("fire_activity_anomaly_detection")
    if not bounds or bounds.first_date is None:
        empty=(daily.withColumn("historical_mean",F.lit(None).cast("double")).withColumn("historical_stddev",F.lit(None).cast("double")).withColumn("z_score",F.lit(None).cast("double")).withColumn("baseline_days",F.lit(0)).withColumn("anomaly_status",F.lit("INSUFFICIENT BASELINE")))
        metric.outputs["daily_grid_status"]=write_parquet(empty,f"{root}/daily_grid_status")
        metric.outputs["unusual_activity"]=write_parquet(empty.filter(F.lit(False)),f"{root}/unusual_activity")
        write_json_summary(empty.filter(F.lit(False)),f"{output}/_api/anomalies/latest",500)
        metric.output_record_count=sum(metric.outputs.values()); metric.status="SUCCEEDED"
        metric.anomaly_count=0
        return metric
    span=(bounds.last_date-bounds.first_date).days
    if span>max_history_days:
        raise ValueError(f"Observed date span {span} exceeds configured maximum {max_history_days} days")
    cells=observations.select("grid_latitude","grid_longitude","grid_cell_id").distinct()
    calendar=spark.sql(f"SELECT explode(sequence(DATE '{bounds.first_date}', DATE '{bounds.last_date}', INTERVAL 1 DAY)) AS acq_date")
    panel=(cells.crossJoin(calendar).join(daily,["grid_latitude","grid_longitude","grid_cell_id","acq_date"],"left")
           .withColumn("current_count",F.coalesce(F.col("current_count"),F.lit(0)).cast("long"))
           .withColumn("day_number",F.datediff("acq_date",F.lit("1970-01-01"))))
    history=Window.partitionBy("grid_cell_id").orderBy("day_number").rangeBetween(-ANOMALY_BASELINE_DAYS,-1)
    stats=(panel.withColumn("baseline_days",F.count("current_count").over(history))
           .withColumn("historical_mean",F.avg("current_count").over(history))
           .withColumn("historical_stddev",F.stddev_pop("current_count").over(history)))
    z=F.when(F.col("historical_stddev")>0,(F.col("current_count")-F.col("historical_mean"))/F.col("historical_stddev")).when(F.col("current_count")==F.col("historical_mean"),F.lit(0.0)).otherwise(F.lit(None).cast("double"))
    unusual=(F.col("baseline_days")>=ANOMALY_BASELINE_DAYS)&(F.col("current_count")>=F.lit(minimum_count))&(F.col("current_count")>F.col("historical_mean")+F.lit(ANOMALY_SIGMA)*F.col("historical_stddev"))
    status=F.when(F.col("baseline_days")<ANOMALY_BASELINE_DAYS,F.lit("INSUFFICIENT BASELINE")).when(unusual,F.lit("UNUSUAL ACTIVITY")).otherwise(F.lit("NORMAL ACTIVITY"))
    # Reused by two writes, an aggregate and the API summary: compute it once.
    classified=stats.withColumn("z_score",z).withColumn("anomaly_status",status).drop("day_number").persist()
    unusual_rows=classified.filter(F.col("anomaly_status")=="UNUSUAL ACTIVITY")
    metric.outputs["daily_grid_status"]=write_parquet(classified,f"{root}/daily_grid_status")
    metric.outputs["unusual_activity"]=write_parquet(unusual_rows,f"{root}/unusual_activity")
    metric.output_record_count=sum(metric.outputs.values()); metric.anomaly_count=metric.outputs["unusual_activity"]
    latest=classified.agg(F.max("acq_date").alias("latest_date")).first().latest_date
    api_latest=classified.filter(F.col("acq_date")==F.lit(latest)).orderBy(F.when(F.col("anomaly_status")=="UNUSUAL ACTIVITY",0).otherwise(1),F.col("current_count").desc(),F.col("grid_cell_id")).limit(500)
    write_json_summary(api_latest,f"{output}/_api/anomalies/latest",500)
    classified.unpersist()
    metric.status="SUCCEEDED"
    return metric
