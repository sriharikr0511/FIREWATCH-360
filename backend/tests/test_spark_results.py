import json
from app.services import spark_results

def test_no_manifest_returns_spark_not_run(monkeypatch,tmp_path):
    monkeypatch.setattr(spark_results,"MANIFEST",tmp_path/"none.json")
    assert spark_results.results()["status"]=="SPARK NOT RUN"
    assert spark_results.summary("temporal","daily")=={"status":"SPARK NOT RUN","rows":[]}

def test_manifest_serves_only_materialized_successful_json(monkeypatch,tmp_path):
    data=tmp_path/"data"/"spark"; folder=data/"runs"/"run-1"/"api"/"temporal"/"daily"; folder.mkdir(parents=True)
    (folder/"part-0000.json").write_text('{"acq_date":"2026-01-01","detection_count":3}\n',encoding="utf-8")
    manifest=tmp_path/"manifest.json"
    manifest.write_text(json.dumps({"runs":[{"run_id":"run-1","execution_status":"SUCCEEDED","execution_mode":"YARN DISTRIBUTED EXECUTION","api_local_path":"runs/run-1/api"}]}),encoding="utf-8")
    monkeypatch.setattr(spark_results,"DATA_ROOT",data.resolve()); monkeypatch.setattr(spark_results,"MANIFEST",manifest)
    result=spark_results.summary("temporal","daily")
    assert result["status"]=="SUCCEEDED"
    assert result["rows"]==[{"acq_date":"2026-01-01","detection_count":3}]

def test_failed_latest_run_is_reported_without_claiming_success(monkeypatch,tmp_path):
    manifest=tmp_path/"manifest.json"
    manifest.write_text(json.dumps({"runs":[{"run_id":"bad-run","execution_status":"FAILED","error_message":"YARN failed"}]}),encoding="utf-8")
    monkeypatch.setattr(spark_results,"MANIFEST",manifest)
    assert spark_results.results()["status"]=="SPARK EXECUTION FAILED"
    assert spark_results.results()["latest_successful_run"] is None
