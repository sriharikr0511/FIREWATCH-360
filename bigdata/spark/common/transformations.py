from __future__ import annotations
from dataclasses import dataclass
from typing import Any

from common.schemas import PIG_COLUMNS, QualityMetrics

@dataclass
class PreparedData:
    observations: Any
    metrics: QualityMetrics

def prepare_observations(spark: Any, input_path: str, grid_resolution: float = 1.0, partitions: int = 0) -> PreparedData:
    from pyspark.sql import Window, functions as F, types as T
    if grid_resolution <= 0:
        raise ValueError("grid resolution must be positive")
    schema=T.StructType([T.StructField(name,T.StringType(),True) for name in PIG_COLUMNS]+[T.StructField("_corrupt_record",T.StringType(),True)])
    raw=(spark.read.format("csv").schema(schema).option("header","false").option("mode","PERMISSIVE")
         .option("columnNameOfCorruptRecord","_corrupt_record").option("nullValue",r"\N").load(input_path))
    casted=raw.select(
        *[F.col(c) for c in PIG_COLUMNS],F.col("_corrupt_record"),
        F.expr("try_cast(latitude as double)").alias("_lat"),F.expr("try_cast(longitude as double)").alias("_lon"),
        F.expr("try_cast(frp_mw as double)").alias("_frp"),
        F.expr("try_cast(brightness as double)").alias("_brightness"),
        F.expr("try_cast(scan as double)").alias("_scan"),F.expr("try_cast(track as double)").alias("_track"),
        F.expr("try_cast(bright_ti5 as double)").alias("_bright_ti5"),
        F.try_to_timestamp(F.concat(F.col("acq_date"),F.lit(" "),F.lpad(F.regexp_replace(F.col("acq_time"),r"\D",""),4,"0")),F.lit("yyyy-MM-dd HHmm")).alias("_acquisition_ts"),
        F.try_to_timestamp(F.col("ingested_at")).alias("_ingested_ts"))
    input_count=int(casted.count())
    coord_invalid=(F.col("_lat").isNull()|F.col("_lon").isNull()|(~F.col("_lat").between(-90.0,90.0))|(~F.col("_lon").between(-180.0,180.0)))
    invalid_coordinates=int(casted.filter(coord_invalid).count())
    valid_condition=(F.col("_corrupt_record").isNull()&F.col("id").isNotNull()&(F.trim("id")!="")&F.col("_lat").between(-90.0,90.0)&F.col("_lon").between(-180.0,180.0)&F.col("_acquisition_ts").isNotNull()&F.col("source").isNotNull()&(F.trim("source")!=""))
    candidates=casted.filter(valid_condition).cache()
    valid_before_dedup=int(candidates.count())
    order=Window.partitionBy("id").orderBy(F.col("_ingested_ts").desc_nulls_last(),F.col("acquired_at").desc_nulls_last())
    unique=candidates.withColumn("_duplicate_rank",F.row_number().over(order)).filter(F.col("_duplicate_rank")==1)
    duplicate_count=max(0,valid_before_dedup-int(unique.count()))
    frp_valid=F.col("_frp").isNotNull()&(~F.isnan(F.col("_frp")))&(F.abs(F.col("_frp"))<F.lit(float("inf")))&(F.col("_frp")>=0)
    valid=(unique.select(
        "id",F.col("_lat").alias("latitude"),F.col("_lon").alias("longitude"),F.col("_brightness").alias("brightness"),F.col("_scan").alias("scan"),F.col("_track").alias("track"),
        F.to_date("_acquisition_ts").alias("acq_date"),F.hour("_acquisition_ts").alias("utc_hour"),F.col("_acquisition_ts").alias("acquisition_timestamp_utc"),
        "satellite","instrument",F.when(F.col("confidence").isNull()|F.trim(F.col("confidence")).isin("","NA","N/A"),F.lit("unclassified")).when(F.trim(F.lower("confidence")).isin("h","high"),F.lit("high")).otherwise(F.lower(F.trim("confidence"))).alias("confidence"),
        "version",F.col("_bright_ti5").alias("bright_ti5"),F.when(frp_valid,F.col("_frp")).otherwise(F.lit(None).cast("double")).alias("frp_mw"),F.upper(F.trim("daynight")).alias("daynight"),"source",F.col("_ingested_ts").alias("ingested_at_utc"),
        F.floor(F.col("_lat")/F.lit(grid_resolution))*F.lit(grid_resolution).alias("grid_latitude"),F.floor(F.col("_lon")/F.lit(grid_resolution))*F.lit(grid_resolution).alias("grid_longitude")))
    valid=valid.withColumn("grid_cell_id",F.concat_ws(":",F.format_string("%.6f",F.col("grid_latitude")),F.format_string("%.6f",F.col("grid_longitude"))))
    valid_count=int(valid.count())
    missing_frp=int(valid.filter(F.col("frp_mw").isNull()).count())
    missing_confidence=int(valid.filter(F.col("confidence")=="unclassified").count())
    metrics=QualityMetrics(input_count,valid_count,max(0,input_count-valid_before_dedup),invalid_coordinates,missing_frp,missing_confidence,duplicate_count)
    candidates.unpersist()
    if partitions>0: valid=valid.repartition(partitions)
    return PreparedData(valid,metrics)
