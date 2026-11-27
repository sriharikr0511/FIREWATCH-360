from __future__ import annotations
from typing import Any

def create_spark_session(app_name: str, master: str) -> Any:
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(app_name).master(master)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "true")
            .getOrCreate())
