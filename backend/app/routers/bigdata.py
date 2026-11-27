from fastapi import APIRouter
from app.services import hadoop_results

router = APIRouter(prefix="/api/v1/bigdata/hadoop", tags=["big-data"])

@router.get("/status")
def hadoop_status(): return hadoop_results.status()

@router.get("/results")
def hadoop_run_results(): return hadoop_results.results()

@router.get("/grid-statistics")
def grid_statistics(): return hadoop_results.job_rows("grid")

@router.get("/satellite-statistics")
def satellite_statistics(): return hadoop_results.job_rows("satellite")

@router.get("/hourly-statistics")
def hourly_statistics(): return hadoop_results.job_rows("hourly")
