import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest
from app.services import pipeline_orchestrator
from app.routers import pipeline as pipeline_api


def test_pipeline_manifest_creation_and_failed_stage_retry_reuses_successes(monkeypatch, tmp_path):
    root = tmp_path / "pipeline"
    monkeypatch.setattr(pipeline_orchestrator, "DATA_ROOT", root)
    monkeypatch.setattr(pipeline_orchestrator, "MANIFEST", root / "manifest.json")
    monkeypatch.setattr(pipeline_orchestrator, "LOCK", root / "pipeline.lock")
    run = pipeline_orchestrator.create_run("run-parent")
    run_doc = json.loads((root / "manifest.json").read_text())
    run_doc["runs"][0]["stages"]["nasa_ingestion"].update(status="SUCCEEDED", record_count=100)
    run_doc["runs"][0]["stages"]["hdfs"].update(status="SUCCEEDED", output_path="/firewatch/landing")
    run_doc["runs"][0]["stages"]["mapreduce"].update(status="SUCCEEDED", technology_run_id="run-parent")
    run_doc["runs"][0]["stages"]["pig"].update(status="FAILED")
    run_doc["runs"][0]["stages"]["spark"].update(status="SKIPPED")
    run_doc["runs"][0]["overall_status"] = "PARTIALLY_COMPLETED"
    (root / "manifest.json").write_text(json.dumps(run_doc))
    pipeline_orchestrator.LOCK.unlink()

    retry = pipeline_orchestrator.create_run(retry_run_id="run-parent")
    assert retry["retry_of"] == "run-parent"
    assert retry["stages"]["nasa_ingestion"]["status"] == "REUSED"
    assert retry["stages"]["hdfs"]["status"] == "REUSED"
    assert retry["stages"]["mapreduce"]["status"] == "REUSED"
    assert retry["stages"]["pig"]["status"] == "QUEUED"
    assert retry["stages"]["spark"]["status"] == "QUEUED"
    assert retry["input_record_count"] == 100
    assert pipeline_orchestrator.lineage(retry["run_id"])["nodes"][0]["execution_id"] == "run-parent"
    pipeline_orchestrator._update(retry["run_id"], lambda value: value.update(overall_status="PARTIALLY_COMPLETED"))
    pipeline_orchestrator.LOCK.unlink()

    retry_again = pipeline_orchestrator.create_run(retry_run_id=retry["run_id"])
    assert retry_again["stages"]["nasa_ingestion"]["status"] == "REUSED"
    assert retry_again["stages"]["hdfs"]["status"] == "REUSED"
    assert retry_again["stages"]["mapreduce"]["status"] == "REUSED"
    assert retry_again["stages"]["pig"]["status"] == "QUEUED"


def test_manifest_prevents_overlapping_runs(monkeypatch, tmp_path):
    root = tmp_path / "pipeline"
    root.mkdir()
    monkeypatch.setattr(pipeline_orchestrator, "DATA_ROOT", root)
    monkeypatch.setattr(pipeline_orchestrator, "MANIFEST", root / "manifest.json")
    monkeypatch.setattr(pipeline_orchestrator, "LOCK", root / "pipeline.lock")
    pipeline_orchestrator.LOCK.write_text("{}")
    with pytest.raises(RuntimeError, match="already active"):
        pipeline_orchestrator.create_run("overlap")


def test_ingestion_count_is_kept_when_a_downstream_stage_fails(monkeypatch, tmp_path):
    root = tmp_path / "pipeline"
    monkeypatch.setattr(pipeline_orchestrator, "DATA_ROOT", root)
    monkeypatch.setattr(pipeline_orchestrator, "MANIFEST", root / "manifest.json")
    monkeypatch.setattr(pipeline_orchestrator, "LOCK", root / "pipeline.lock")
    run = pipeline_orchestrator.create_run("run-count")

    pipeline_orchestrator._stage(run["run_id"], "nasa_ingestion", "SUCCEEDED", record_count=42)

    assert pipeline_orchestrator.get_run(run["run_id"])["input_record_count"] == 42


def test_hdfs_upload_error_includes_command_stderr(monkeypatch, tmp_path, capsys):
    script = Path(__file__).resolve().parents[2] / "bigdata" / "hadoop-mapreduce" / "scripts" / "upload_landing.py"
    spec = importlib.util.spec_from_file_location("upload_landing", script)
    uploader = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(uploader)
    landing = tmp_path / "landing"
    landing.mkdir()
    (landing / "input.csv").write_text("source,acq_date\nVIIRS_NOAA21_NRT,2026-11-15\n", encoding="utf-8")
    monkeypatch.setattr(sys, "argv", ["upload_landing.py", "--landing", str(landing)])

    def run(command, **kwargs):
        if "-cat" in command:
            raise subprocess.CalledProcessError(1, command, stderr="Manifest not found")
        if "-test" in command:
            return subprocess.CompletedProcess(command, 1, stdout="", stderr="")
        if "-put" in command:
            raise subprocess.CalledProcessError(1, command, stderr="NameNode unavailable")
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setattr(uploader.subprocess, "run", run)

    assert uploader.main() == 2
    assert "NameNode unavailable" in capsys.readouterr().err


def test_sensitive_value_redaction():
    secret = "FIRMS_MAP_KEY=private-value"
    safe = pipeline_orchestrator._safe(secret)
    assert "private-value" not in safe
    assert "REDACTED" in safe


def test_pdf_report_has_pdf_signature():
    pdf = pipeline_api._plain_pdf(["FIREWATCH test report", "Unavailable analytics remain labeled."])
    assert pdf.startswith(b"%PDF-1.4")
    assert pdf.endswith(b"%%EOF")


def test_pipeline_status_and_intelligence_route_functions(monkeypatch, tmp_path):
    pipeline_root = tmp_path / "pipeline"
    monkeypatch.setattr(pipeline_orchestrator, "DATA_ROOT", pipeline_root)
    monkeypatch.setattr(pipeline_orchestrator, "MANIFEST", pipeline_root / "manifest.json")
    monkeypatch.setattr(pipeline_orchestrator, "LOCK", pipeline_root / "pipeline.lock")
    from app.main import app
    paths = set(app.openapi()["paths"])
    assert "/api/v1/pipeline/status" in paths
    assert "/api/v1/pipeline/runs/{run_id}/lineage" in paths
    assert "/api/v1/intelligence/overview" in paths
    assert "/api/v1/intelligence/report" in paths
    assert pipeline_api.pipeline_status()["active"] is False
    assert pipeline_api.intelligence_overview()["metrics"]["total_observations"]["status"] == "UNAVAILABLE"
    assert pipeline_api.intelligence_report("json").headers["content-disposition"].endswith("firewatch-intelligence.json")
    assert pipeline_api.intelligence_report("pdf").media_type == "application/pdf"
    assert pipeline_api.intelligence_report("csv").media_type == "text/csv"

