from common.schemas import classify_anomaly

def test_seven_day_baseline_flags_project_defined_spike():
    result=classify_anomaly(10,[1,1,1,1,1,1,1],minimum_count=5)
    assert result["status"]=="UNUSUAL ACTIVITY"
    assert result["baseline_days"]==7
    assert result["historical_mean"]==1
    assert result["historical_stddev"]==0
    assert result["z_score"] is None  # zero variance makes the z-score undefined

def test_insufficient_baseline_and_minimum_current_activity():
    assert classify_anomaly(50,[1,1,1,1,1,1],5)["status"]=="INSUFFICIENT BASELINE"
    assert classify_anomaly(2,[0,0,0,0,0,0,0],5)["status"]=="NORMAL ACTIVITY"

def test_nonzero_standard_deviation_and_normal_classification():
    result=classify_anomaly(4,[1,1,2,1,2,1,1],minimum_count=5)
    assert result["status"]=="NORMAL ACTIVITY"
    assert result["z_score"] is not None
