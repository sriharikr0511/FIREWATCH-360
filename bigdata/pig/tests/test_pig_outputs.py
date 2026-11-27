import csv
import math
from datetime import date, datetime
from pathlib import Path

FIXTURE=Path(__file__).resolve().parents[1]/"input"/"sample_fires.csv"

def fixture_rows():
    with FIXTURE.open(encoding="utf-8",newline="") as f:
        lines=(line for line in f if not line.startswith("#"))
        return list(csv.DictReader(lines))

def valid(row):
    try:
        lat,lon=float(row["latitude"]),float(row["longitude"])
        date.fromisoformat(row["acq_date"])
        if not row["acq_time"].isdigit() or not 1<=len(row["acq_time"])<=4: return False
        if not row["id"] or not row["source"] or not row["acquired_at"]: return False
        return -90<=lat<=90 and -180<=lon<=180
    except (ValueError,TypeError): return False

def test_invalid_row_and_null_frp_handling_fixture_only():
    rows=fixture_rows(); clean=[r for r in rows if valid(r)]
    assert len(rows)==4 and len(clean)==3
    assert clean[-1]["frp"]==""  # valid detection retained without optional FRP

def test_confidence_frp_bands_negative_cells_and_day_night_fixture_only():
    rows=fixture_rows(); clean=[r for r in rows if valid(r)]
    assert sum(r["confidence"].lower() in {"h","high"} for r in clean)==1
    bands={0:"0-20 MW",19.9:"0-20 MW",20:"20-50 MW",49.9:"20-50 MW",50:"50-100 MW",99.9:"50-100 MW",100:"100+ MW"}
    classify=lambda v:"0-20 MW" if v<20 else "20-50 MW" if v<50 else "50-100 MW" if v<100 else "100+ MW"
    assert all(classify(value)==expected for value,expected in bands.items())
    assert math.floor(float(clean[1]["latitude"]))==-1
    assert math.floor(float(clean[1]["longitude"]))==-79
    assert {r["daynight"] for r in clean}=={"D","N"}
    assert sum(r["daynight"]=="D" for r in clean)==1

def test_duplicate_policy_and_project_hotspot_threshold_fixture_only():
    rows=fixture_rows(); duplicate=dict(rows[0]); duplicate["ingested_at"]="2026-01-03T00:00:00+00:00"; rows.append(duplicate)
    unique={}
    for row in rows:
        if valid(row) and (row["id"] not in unique or row["ingested_at"]>unique[row["id"]]["ingested_at"]): unique[row["id"]]=row
    assert len(unique)==3
    qualifying=[r for r in unique.values() if r["frp"] and float(r["frp"])>=50]
    assert len(qualifying)==1

def test_pig_scripts_have_real_stores_and_master_invokes_all_five():
    root=Path(__file__).resolve().parents[1]/"scripts"
    expected=["01_clean_fire_data.pig","02_high_confidence_analysis.pig","03_frp_distribution.pig","04_day_night_analysis.pig","05_high_intensity_hotspots.pig"]
    for name in expected:
        text=(root/name).read_text(encoding="utf-8")
        assert "LOAD " in text and "FILTER " in text and "STORE " in text
    master=(root/"firewatch_pipeline.pig").read_text(encoding="utf-8")
    assert all(name in master for name in expected)
    assert "LIMIT RANKED 20" in (root/expected[-1]).read_text(encoding="utf-8")
