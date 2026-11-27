from common.schemas import parse_acquisition_utc

def test_daily_hour_and_utc_features_from_acquisition_fields():
    dt=parse_acquisition_utc("2026-11-15","0915")
    assert dt.isoformat()=="2026-11-15T09:15:00+00:00"
    assert (dt.date().isoformat(),dt.hour)==("2026-11-15",9)
