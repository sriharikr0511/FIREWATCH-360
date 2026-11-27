import csv
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
FIXTURE = Path(__file__).resolve().parents[1] / "input" / "sample_fires.csv"
EXPECTED = ["id","latitude","longitude","brightness","scan","track","acq_date","acq_time","acquired_at","satellite","instrument","confidence","version","bright_ti5","frp","daynight","source","ingested_at"]
sys.path.insert(0,str(ROOT/"bigdata"/"pig"/"runner"))
from run_pig_pipeline import OUTPUTS

def test_fixture_and_pig_loader_use_normalized_landing_schema():
    lines=FIXTURE.read_text(encoding="utf-8").splitlines()
    assert lines[0].startswith("# TEST FIXTURE ONLY")
    actual=next(csv.reader([lines[1]]))
    assert actual==EXPECTED
    script=(ROOT/"bigdata"/"pig"/"scripts"/"01_clean_fire_data.pig").read_text(encoding="utf-8")
    for field in EXPECTED: assert re.search(rf"\b{field}\s*:",script)
    assert "PigStorage(',')" in script
    assert "latitude != 'latitude'" in script  # also excludes repeated partition headers

def test_manifest_schemas_include_spark_clean_and_all_analytics():
    assert OUTPUTS["clean_detections"][1]==["id","latitude","longitude","brightness","scan","track","acq_date","acq_time","acquired_at","satellite","instrument","confidence","version","bright_ti5","frp_mw","daynight","source","ingested_at"]
    assert {"confidence_by_satellite","frp_by_band","day_night_by_grid","hotspots_top20"}.issubset(OUTPUTS)

