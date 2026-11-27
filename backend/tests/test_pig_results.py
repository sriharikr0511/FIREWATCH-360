import json

from app.services import pig_results


def test_missing_manifest_is_not_run(monkeypatch, tmp_path):
    monkeypatch.setattr(pig_results, "MANIFEST", tmp_path / "missing.json")
    assert pig_results.results()["status"] == "NOT RUN"
    assert pig_results.results()["latest_successful_run"] is None
    assert pig_results.operation("frp_by_band")["status"] == "NOT RUN"


def test_reads_manifest_counts_and_csv_without_fabricating_rows(monkeypatch, tmp_path):
    root=tmp_path / "data" / "pig"
    part=root / "runs" / "run-1" / "frp" / "by-band"
    part.mkdir(parents=True)
    (part / "part-r-00000").write_text("0-20 MW,4,8.5,19.0\n",encoding="utf-8")
    manifest=tmp_path / "run-manifest.json"
    manifest.write_text(json.dumps({"runs":[{"run_id":"run-1","execution_status":"SUCCEEDED","outputs":{"frp_by_band":{"local_path":"runs/run-1/frp/by-band","record_count":1,"schema":["frp_band","detection_count","average_frp_mw","maximum_frp_mw"]}}}]}),encoding="utf-8")
    monkeypatch.setattr(pig_results,"DATA_ROOT",root.resolve())
    monkeypatch.setattr(pig_results,"MANIFEST",manifest)
    result=pig_results.operation("frp_by_band")
    assert result["record_count"]==1
    assert result["rows"]==[{"frp_band":"0-20 MW","detection_count":"4","average_frp_mw":"8.5","maximum_frp_mw":"19.0"}]
    assert pig_results.results()["latest_successful_run"]["run_id"]=="run-1"

