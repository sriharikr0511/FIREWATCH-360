from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.services import hadoop_results, pig_results, spark_results
from app.services.pipeline_orchestrator import list_runs


def _metric(value: Any, source: str) -> dict[str, Any]:
    return {"value": value, "status": "AVAILABLE" if value is not None else "UNAVAILABLE", "source": source}


def overview() -> dict[str, Any]:
    pig = pig_results.results().get("latest_successful_run")
    spark = spark_results.latest_successful()
    hadoop = hadoop_results.results().get("latest_run")
    run = next((item for item in list_runs() if item.get("overall_status") == "SUCCESS"), None)
    total = (spark or {}).get("input_record_count")
    total_source = "PySpark input metrics"
    if total is None and pig:
        total, total_source = pig.get("valid_record_count"), "Pig valid records"
    high_confidence = (pig or {}).get("high_confidence_count")
    frp_rows = pig_results.operation("frp_by_band")
    average_frp = None
    if frp_rows.get("status") == "SUCCEEDED":
        weighted = [(float(row["average_frp_mw"]), int(row["detection_count"])) for row in frp_rows.get("rows", [])
                    if row.get("average_frp_mw") not in (None, "") and row.get("detection_count") not in (None, "")]
        if weighted:
            average_frp = sum(avg * count for avg, count in weighted) / sum(count for _, count in weighted)
    grid = hadoop_results.job_rows("grid")
    hotspots, anomalies = spark_results.hotspots(), spark_results.anomalies()
    satellite = spark_results.satellites().get("by_source", {})
    daily = spark_results.temporal().get("daily", {})
    days = [str(row.get("acq_date")) for row in daily.get("rows", []) if row.get("acq_date")]
    analysis_period = {"start_date": min(days), "end_date": max(days), "source": "PySpark daily temporal output"} if days else None
    latest_success = (run or {}).get("completion_time") or (spark or {}).get("completion_time") or (pig or {}).get("completion_time")
    return {
        "status": "AVAILABLE" if any((pig, spark, hadoop if (hadoop or {}).get("status") == "SUCCEEDED" else None)) else "ANALYTICS NOT RUN",
        "latest_successful_processing_time": latest_success,
        "analysis_period": analysis_period,
        "metrics": {
            "total_observations": _metric(total, total_source if total is not None else "none"),
            "high_confidence_detections": _metric(high_confidence, "Pig confidence output"),
            "average_frp_mw": _metric(round(average_frp, 4) if average_frp is not None else None, "Pig FRP distribution"),
        },
        "highest_activity_grid_cells": grid if grid.get("status") == "SUCCEEDED" else {"status": "UNAVAILABLE", "rows": []},
        "persistent_hotspots": hotspots,
        "statistical_activity_anomalies": anomalies,
        "satellite_distribution": satellite if satellite.get("status") == "SUCCEEDED" else {"status": "UNAVAILABLE", "rows": []},
        "temporal_activity": spark_results.temporal(),
        "source_runs": {
            "pipeline_run_id": (run or {}).get("run_id"),
            "hadoop_run_id": (hadoop or {}).get("run_id"),
            "pig_run_id": (pig or {}).get("run_id"),
            "spark_run_id": (spark or {}).get("run_id"),
            "all_from_same_pipeline": bool(run and all(value is not None and run.get("stages", {}).get(key, {}).get("technology_run_id") == value
                                                       for key, value in (("mapreduce", (hadoop or {}).get("run_id")),
                                                                          ("pig", (pig or {}).get("run_id")),
                                                                          ("spark", (spark or {}).get("run_id"))))),
        },
        "technology_status": {"hadoop": hadoop_results.status(), "pig": pig_results.status(), "spark": spark_results.status()},
        "basis": "Manifest-backed completed outputs only. Satellite detections are observations, not independent fire incidents. Anomalies are statistical detection-count deviations, not forecasts.",
    }


def report() -> dict[str, Any]:
    return {"generated_at": datetime.now(timezone.utc).isoformat(), "project": "FIREWATCH 360", "overview": overview(),
            "pipeline_history": list_runs()[:25],
            "limitations": ["Only outputs backed by successful execution manifests are included.",
                            "Unavailable analytics are returned as unavailable, not replaced with demonstration values.",
                            "Satellite detections do not necessarily represent unique fires."]}
