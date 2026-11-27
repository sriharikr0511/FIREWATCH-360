import csv
from datetime import timezone
from pathlib import Path
import pytest
from common.schemas import PIG_COLUMNS, parse_acquisition_utc, parse_coordinate, grid_identifier, validate_pig_columns
from common.manifest import validate_run_manifest

ROOT=Path(__file__).resolve().parents[1]
FIXTURE=ROOT/"input"/"sample_fires.csv"

def rows():
    with FIXTURE.open(encoding="utf-8",newline="") as f:
        return list(csv.DictReader(line for line in f if not line.startswith("#")))

def test_pig_schema_and_fixture_shape():
    validate_pig_columns(PIG_COLUMNS)
    assert len(rows())==10
    with pytest.raises(ValueError): validate_pig_columns(PIG_COLUMNS[:-1])

def test_numeric_coordinate_validation_and_negative_floor():
    assert parse_coordinate("10.25","-0.25")== (10.25,-0.25)
    assert parse_coordinate("-91","80") is None
    assert parse_coordinate("NaN","20") is None
    assert grid_identifier(10.25,-0.25)==(10.0,-1.0,"10.000000:-1.000000")
    assert grid_identifier(-0.25,-78.25)[:2]==(-1.0,-79.0)

def test_utc_hhmm_parse_and_optional_frp_and_confidence():
    assert parse_acquisition_utc("2026-01-03","0005").hour==0
    parsed=parse_acquisition_utc("2026-01-03","5")
    assert parsed.hour==0 and parsed.minute==5 and parsed.tzinfo==timezone.utc
    assert parse_acquisition_utc("bad-date","1200") is None
    valid=[r for r in rows() if parse_coordinate(r["latitude"],r["longitude"]) and parse_acquisition_utc(r["acq_date"],r["acq_time"])]
    assert any(r["frp_mw"]=="" for r in valid)  # optional FRP does not discard the detection
    assert {r["confidence"] for r in valid}>={"high","nominal","low"}

def test_manifest_requires_real_mode_application_and_five_completed_jobs():
    valid={"run_id":"fixture-run","spark_version":"4.3.0","hadoop_version":"3.5.0","execution_mode":"YARN DISTRIBUTED EXECUTION","spark_application_id":"application_1_1","spark_master":"yarn","input_hdfs_path":"hdfs:///pig/clean","output_hdfs_path":"hdfs:///spark/run_id=fixture-run","start_time":"2026-01-09T00:00:00Z","completion_time":"2026-01-09T00:00:01Z","duration_seconds":1.0,"input_record_count":8,"valid_record_count":8,"invalid_record_count":0,"duplicate_record_count":0,"output_record_count":10,"hotspot_count":1,"anomaly_count":1,"jobs_completed":5,"jobs_failed":0,"execution_status":"SUCCEEDED"}
    validate_run_manifest(valid)
    valid["jobs_completed"]=4
    with pytest.raises(ValueError,match="five jobs"): validate_run_manifest(valid)
