import json

from app.services import hadoop_results


def test_no_cluster_reports_not_configured_and_not_run(monkeypatch, tmp_path):
    monkeypatch.setattr(hadoop_results, "MANIFEST", tmp_path / "absent.json")
    monkeypatch.setattr(hadoop_results.shutil, "which", lambda _: None)
    monkeypatch.delenv("FIREWATCH_HDFS_URI", raising=False)
    assert hadoop_results.status()["hdfs_status"] == "HADOOP NOT CONFIGURED"
    assert hadoop_results.results()["status"] == "NOT RUN"
    assert hadoop_results.job_rows("grid")["rows"] == []


def test_only_reads_manifested_outputs_under_hadoop_data(monkeypatch, tmp_path):
    data_root = tmp_path / "data" / "hadoop"
    output = data_root / "runs" / "run-a" / "grid"
    output.mkdir(parents=True)
    (output / "part-r-00000").write_text("grid_latitude,detection_count\n1,4\n", encoding="utf-8")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"runs": [{"status": "SUCCEEDED", "jobs": {"grid": {"status": "SUCCEEDED", "local_output": str(output)}}}]}), encoding="utf-8")
    monkeypatch.setattr(hadoop_results, "MANIFEST", manifest)
    monkeypatch.setattr(hadoop_results, "DATA_ROOT", data_root.resolve())
    result = hadoop_results.job_rows("grid")
    assert result["status"] == "SUCCEEDED"
    assert result["rows"] == [{"grid_latitude": "1", "detection_count": "4"}]
