from __future__ import annotations

import hmac
import ipaddress
import json
import csv
import io
from fastapi import APIRouter, BackgroundTasks, Header, HTTPException, Request
from fastapi.responses import Response

from app.config import get_settings
from app.services import pipeline_orchestrator as pipeline
from app.services.pipeline_results import overview, report

router = APIRouter(tags=["pipeline", "intelligence"])


@router.get("/api/v1/pipeline/status")
def pipeline_status():
    return pipeline.status()


@router.get("/api/v1/pipeline/history")
def pipeline_history():
    return pipeline.list_runs()


@router.get("/api/v1/pipeline/runs/{run_id}")
def pipeline_run(run_id: str):
    result = pipeline.get_run(run_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Pipeline run not found")
    return result


@router.get("/api/v1/pipeline/runs/{run_id}/lineage")
def pipeline_lineage(run_id: str):
    result = pipeline.lineage(run_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Pipeline run not found")
    return result


@router.get("/api/v1/intelligence/overview")
def intelligence_overview():
    return overview()


@router.get("/api/v1/intelligence/report")
def intelligence_report(format: str = "json"):
    data = report()
    if format == "json":
        return Response(json.dumps(data, indent=2, default=str), media_type="application/json",
                        headers={"Content-Disposition": "attachment; filename=firewatch-intelligence.json"})
    view = data["overview"]
    if format == "csv":
        stream = io.StringIO(newline="")
        writer = csv.writer(stream)
        writer.writerow(("record_type", "metric", "value", "status", "source"))
        for key, value in view.get("metrics", {}).items():
            item = value.get("value")
            writer.writerow(("metric", key, item, value.get("status", "UNAVAILABLE"), value.get("source", "unknown")))
        for kind, source_key in (("grid", "highest_activity_grid_cells"), ("hotspot", "persistent_hotspots"),
                                 ("anomaly", "statistical_activity_anomalies"), ("satellite", "satellite_distribution")):
            block = view.get(source_key, {})
            if block.get("status") == "SUCCEEDED":
                for row in block.get("rows", []):
                    writer.writerow((kind, "", json.dumps(row, ensure_ascii=True, separators=(",", ":")), block["status"], source_key))
        for series_name, block in view.get("temporal_activity", {}).items():
            if block.get("status") == "SUCCEEDED":
                for row in block.get("rows", []):
                    writer.writerow(("temporal", series_name, json.dumps(row, ensure_ascii=True, separators=(",", ":")), block["status"], "PySpark"))
        return Response(stream.getvalue(), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=firewatch-intelligence.csv"})
    if format == "pdf":
        lines = ["FIREWATCH 360 - CONSOLIDATED INTELLIGENCE REPORT", "Project overview: NASA FIRMS observations analyzed by Hadoop, Pig and Spark.", f"Generated: {data['generated_at']}",
                 f"Status: {view['status']}", f"Latest successful processing: {view.get('latest_successful_processing_time') or 'Unavailable'}"]
        latest = data.get("pipeline_history", [{}])[0] if data.get("pipeline_history") else {}
        lines.append(f"Pipeline run: {latest.get('run_id', 'Unavailable')} ({latest.get('overall_status', 'Unavailable')})")
        period = view.get("analysis_period")
        lines.append("Analysis period: " + (f"{period['start_date']} to {period['end_date']} ({period['source']})" if period else "Unavailable"))
        for stage in (latest.get("stages") or {}):
            details = latest["stages"][stage]
            lines.append(f"{stage}: {details.get('status', 'Unavailable')} | version {details.get('software_version') or 'Unavailable'} | records {details.get('record_count') if details.get('record_count') is not None else 'Unavailable'}")
            if details.get("input_path"):
                lines.append(f"  Input: {details['input_path']}")
            if details.get("output_path"):
                lines.append(f"  Output: {details['output_path']}")
        nasa = (latest.get("stages") or {}).get("nasa_ingestion", {}).get("result", {})
        if nasa:
            lines.append("NASA sources: " + ", ".join(nasa.get("sources_succeeded", [])))
        for key, item in view.get("metrics", {}).items():
            lines.append(f"{key}: {item.get('value') if item.get('value') is not None else 'Unavailable'} ({item.get('status')})")
        for key in ("highest_activity_grid_cells", "persistent_hotspots", "statistical_activity_anomalies", "satellite_distribution"):
            block = view.get(key, {})
            lines.append(f"{key}: {block.get('status', 'UNAVAILABLE')} | rows {len(block.get('rows', []))}")
            for row in block.get("rows", [])[:5]:
                lines.append(json.dumps(row, ensure_ascii=True, separators=(",", ":")))
        lines.extend(["", view.get("basis", ""), "", "Limitations:", *data["limitations"]])
        return Response(_plain_pdf(lines), media_type="application/pdf", headers={"Content-Disposition": "attachment; filename=firewatch-intelligence.pdf"})
    raise HTTPException(status_code=422, detail="format must be json, csv, or pdf")


def _plain_pdf(lines: list[str]) -> bytes:
    safe = [line.encode("ascii", "replace").decode("ascii").replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")[:130] for line in lines[:45]]
    commands = ["BT", "/F1 10 Tf", "48 760 Td", "14 TL"]
    for i, line in enumerate(safe):
        if i:
            commands.append("T*")
        commands.append(f"({line}) Tj")
    commands.append("ET")
    stream = "\n".join(commands).encode("ascii")
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>", b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
               b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
               b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
               b"<< /Length " + str(len(stream)).encode() + b" >>\nstream\n" + stream + b"\nendstream"]
    output, offsets = bytearray(b"%PDF-1.4\n"), [0]
    for number, obj in enumerate(objects, 1):
        offsets.append(len(output))
        output.extend(f"{number} 0 obj\n".encode() + obj + b"\nendobj\n")
    xref = len(output)
    output.extend(f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode())
    for offset in offsets[1:]:
        output.extend(f"{offset:010d} 00000 n \n".encode())
    output.extend(f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF".encode())
    return bytes(output)


@router.post("/api/v1/pipeline/run", status_code=202)
def start_pipeline(request: Request, background: BackgroundTasks, retry_run_id: str | None = None, x_ingestion_token: str | None = Header(default=None)):
    settings = get_settings()
    if settings.ingestion_trigger_token:
        if not x_ingestion_token or not hmac.compare_digest(x_ingestion_token, settings.ingestion_trigger_token):
            raise HTTPException(status_code=401, detail="A valid X-Ingestion-Token is required")
    else:
        host = request.client.host if request.client else ""
        try:
            if not ipaddress.ip_address(host).is_loopback:
                raise HTTPException(status_code=403, detail="Pipeline execution is localhost-only unless a trigger token is configured")
        except ValueError:
            raise HTTPException(status_code=403, detail="Pipeline execution is localhost-only unless a trigger token is configured")
    try:
        run = pipeline.create_run(retry_run_id=retry_run_id)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="Pipeline run to retry was not found") from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    background.add_task(pipeline.execute, run["run_id"], request.app.state.ingestion_service)
    return {"run_id": run["run_id"], "retry_of": retry_run_id, "status": "QUEUED", "status_url": f"/api/v1/pipeline/runs/{run['run_id']}"}
