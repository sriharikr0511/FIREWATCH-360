from __future__ import annotations

import asyncio
import copy
import ctypes
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.config import BACKEND_ROOT, Settings
from app.services.ingestion_service import IngestionService

ROOT = BACKEND_ROOT.parent
DATA_ROOT = (BACKEND_ROOT / "data" / "pipeline").resolve()
MANIFEST = Path(os.environ.get("FIREWATCH_PIPELINE_MANIFEST", str(DATA_ROOT / "run-manifest.json"))).resolve()
LOCK = DATA_ROOT / "pipeline.lock"
_LOCK = threading.RLock()
_SECRET = re.compile(r"(?i)(map_key|api[_-]?key|token)([=: /]+)[^\s&]+")


def _safe(text: str) -> str:
    return _SECRET.sub(r"\1\2[REDACTED]", text)[-4000:]


def _last_json_object(output: str) -> dict[str, Any]:
    """Return the record a stage runner printed last, whether on one line or many."""
    decoder = json.JSONDecoder()
    # A top-level object starts at the beginning of a line; nested ones are indented.
    for match in reversed(list(re.finditer(r"(?m)^\{", output))):
        try:
            value, _ = decoder.raw_decode(output, match.start())
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    return {}


def _read() -> dict[str, Any]:
    try:
        value = json.loads(MANIFEST.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {"runs": []}
    except (OSError, json.JSONDecodeError):
        return {"runs": []}


def _save(doc: dict[str, Any]) -> None:
    DATA_ROOT.mkdir(parents=True, exist_ok=True)
    _atomic_json_write(MANIFEST, doc)


def _atomic_json_write(path: Path, doc: dict[str, Any]) -> None:
    """Atomically replace a JSON manifest, tolerating short Windows file locks."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(json.dumps(doc, indent=2, default=str), encoding="utf-8")
        for attempt in range(10):
            try:
                os.replace(tmp, path)
                return
            except PermissionError:
                if attempt == 9:
                    raise
                # Antivirus/indexer readers can briefly deny replacement on Windows.
                time.sleep(min(0.05 * (2 ** attempt), 0.5))
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def _process_alive(pid: Any) -> bool:
    try:
        pid = int(pid)
        if pid <= 0:
            return False
        if os.name == "nt":
            from ctypes import wintypes
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            kernel32.OpenProcess.restype = wintypes.HANDLE
            kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
            kernel32.CloseHandle.restype = wintypes.BOOL
            handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
            if handle:
                kernel32.CloseHandle(handle)
                return True
            return ctypes.get_last_error() == 5  # Access denied means the process exists.
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except (TypeError, ValueError, ProcessLookupError, OSError):
        return False


def _fail_orphaned_child_manifest(directory: str, filename: str, run_id: str, now: datetime,
                                  status_key: str, running_value: str, failed_value: str,
                                  completion_key: str, error_key: str) -> None:
    manifest_path = Path(os.environ.get(f"FIREWATCH_{directory.upper()}_RUN_MANIFEST",
                                        str(BACKEND_ROOT / "data" / directory / filename))).resolve()
    try:
        doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    changed = False
    for child in doc.get("runs", []):
        if child.get("run_id") != run_id or child.get(status_key) != running_value:
            continue
        child[status_key] = failed_value
        child[completion_key] = now.isoformat()
        child[error_key] = "Pipeline process stopped before this technology stage recorded completion."
        start_key = "start_time" if "start_time" in child else "started_at"
        try:
            child["duration_seconds"] = round((now - datetime.fromisoformat(child[start_key])).total_seconds(), 3)
        except (KeyError, TypeError, ValueError):
            child["duration_seconds"] = None
        changed = True
    if changed:
        _atomic_json_write(manifest_path, doc)
def _recover_abandoned_run() -> None:
    """Turn orphaned RUNNING stages into an explicit failed run after a crash/reboot."""
    if not LOCK.is_file():
        return
    try:
        lock = json.loads(LOCK.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    # A lock that names no process cannot be proven abandoned, so it stays held.
    if "pid" not in lock or _process_alive(lock["pid"]):
        return
    run_id = lock.get("run_id")
    doc = _read()
    run = next((item for item in doc.get("runs", []) if item.get("run_id") == run_id), None)
    if run and run.get("overall_status") in {"QUEUED", "RUNNING"}:
        now = datetime.now(timezone.utc)
        for name, stage in run.get("stages", {}).items():
            if stage.get("status") == "RUNNING":
                stage.update(status="FAILED", error="Pipeline process ended before the stage recorded a result.", completion_time=now.isoformat())
            elif stage.get("status") == "QUEUED":
                stage.update(status="SKIPPED", reason="Pipeline process ended before this stage started.", completion_time=now.isoformat())
        try:
            started = datetime.fromisoformat(run["start_time"])
            run["duration_seconds"] = round((now - started).total_seconds(), 3)
        except (KeyError, ValueError):
            run["duration_seconds"] = None
        run.update(overall_status="FAILED", completion_time=now.isoformat(), current_stage="INTERRUPTED")
        run.setdefault("error_details", []).append({"stage": "pipeline", "error": "Recovered stale execution lock after the runner process stopped."})
        _save(doc)
        _fail_orphaned_child_manifest("pig", "run-manifest.json", str(run_id), now,
                                      "execution_status", "RUNNING", "FAILED", "completion_time", "error_message")
        _fail_orphaned_child_manifest("spark", "run-manifest.json", str(run_id), now,
                                      "execution_status", "RUNNING", "FAILED", "completion_time", "error_message")
        _fail_orphaned_child_manifest("hadoop", "run-manifest.json", str(run_id), now,
                                      "status", "RUNNING", "FAILED", "completed_at", "error")
    try:
        LOCK.unlink()
    except OSError:
        pass


def create_run(run_id: str | None = None, retry_run_id: str | None = None) -> dict[str, Any]:
    DATA_ROOT.mkdir(parents=True, exist_ok=True)
    _recover_abandoned_run()
    run_id = run_id or (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8])
    now = datetime.now(timezone.utc).isoformat()
    run = {
        "run_id": run_id, "start_time": now, "completion_time": None, "duration_seconds": None,
        "retry_of": retry_run_id,
        "overall_status": "QUEUED", "current_stage": "NASA_INGESTION",
        "stages": {name: {"status": "QUEUED", "execution_id": run_id}
                   for name in ("nasa_ingestion", "hdfs", "mapreduce", "pig", "spark")},
        "input_record_count": None, "output_record_count": None,
        "hadoop_manifest_path": str(BACKEND_ROOT / "data" / "hadoop" / "run-manifest.json"),
        "pig_manifest_path": str(BACKEND_ROOT / "data" / "pig" / "run-manifest.json"),
        "spark_manifest_path": str(BACKEND_ROOT / "data" / "spark" / "run-manifest.json"),
        "final_output_path": None, "error_details": [],
    }
    with _LOCK:
        doc = _read()
        if any(r.get("overall_status") in {"QUEUED", "RUNNING"} for r in doc.get("runs", [])) or LOCK.exists():
            raise RuntimeError("A FIREWATCH pipeline execution is already active")
        if retry_run_id:
            parent = next((r for r in doc.get("runs", []) if r.get("run_id") == retry_run_id), None)
            if parent is None:
                raise KeyError(retry_run_id)
            previous = parent.get("stages", {})
            if all(stage.get("status") in {"SUCCEEDED", "REUSED"} for stage in previous.values()):
                raise ValueError("The selected pipeline run has no failed or incomplete stages to retry")
            reusable = {
                "nasa_ingestion": (),
                "hdfs": ("nasa_ingestion",),
                "mapreduce": ("nasa_ingestion", "hdfs"),
                "pig": ("nasa_ingestion", "hdfs"),
                "spark": ("nasa_ingestion", "hdfs", "pig"),
            }
            for name, stage in previous.items():
                prerequisites_ok = all(previous.get(dep, {}).get("status") in {"SUCCEEDED", "REUSED"} for dep in reusable.get(name, ()))
                if stage.get("status") in {"SUCCEEDED", "REUSED"} and prerequisites_ok:
                    run["stages"][name] = {**copy.deepcopy(stage), "status": "REUSED", "reused_from": retry_run_id}
            run["input_record_count"] = run["stages"]["nasa_ingestion"].get("record_count") if run["stages"]["nasa_ingestion"]["status"] == "REUSED" else None
        try:
            with LOCK.open("x", encoding="utf-8") as lock:
                lock.write(json.dumps({"run_id": run_id, "pid": os.getpid(), "started_at": now}))
        except FileExistsError as exc:
            raise RuntimeError("A FIREWATCH pipeline execution is already active") from exc
        doc.setdefault("runs", []).append(run)
        doc["latest_run_id"] = run_id
        try:
            _save(doc)
        except Exception:
            LOCK.unlink(missing_ok=True)
            raise
    return run


def _update(run_id: str, fn) -> dict[str, Any]:
    with _LOCK:
        doc = _read()
        run = next((r for r in doc.get("runs", []) if r.get("run_id") == run_id), None)
        if run is None:
            raise KeyError(run_id)
        fn(run)
        _save(doc)
        return run


def _stage(run_id: str, name: str, status: str, **details: Any) -> None:
    def apply(run):
        now = datetime.now(timezone.utc)
        run["current_stage"] = name.upper()
        stage = run["stages"].setdefault(name, {})
        if status == "RUNNING":
            stage.setdefault("start_time", now.isoformat())
        stage.update({"status": status, **details})
        if name == "nasa_ingestion" and details.get("record_count") is not None:
            run["input_record_count"] = details["record_count"]
        if status not in {"RUNNING", "QUEUED", "REUSED"}:
            stage["completion_time"] = now.isoformat()
            try:
                stage["duration_seconds"] = round((now - datetime.fromisoformat(stage["start_time"])).total_seconds(), 3)
            except (KeyError, ValueError):
                stage["duration_seconds"] = None
        if status != "RUNNING":
            # One branch finishing must not hide another that is still working.
            running = [other for other, value in run["stages"].items() if value.get("status") == "RUNNING"]
            if running:
                run["current_stage"] = running[-1].upper()
    _update(run_id, apply)


def _wsl_distro(wsl: str) -> str | None:
    """Pick a real Linux distribution for WSL commands.

    WSL resolves ``--exec`` against the *default* distribution, which on machines
    with Docker Desktop is ``docker-desktop`` -- an image without ``/bin/bash``.
    That produced ``execvpe(bash) failed``. FIREWATCH_WSL_DISTRO overrides the
    choice explicitly.
    """
    configured = os.environ.get("FIREWATCH_WSL_DISTRO", "").strip()
    if configured:
        return configured
    try:
        listing = subprocess.run([wsl, "--list", "--quiet"], capture_output=True, timeout=30)
        raw = listing.stdout or b""
        text = raw.decode("utf-16-le", errors="ignore") if b"\x00" in raw else raw.decode("utf-8", errors="ignore")
        names = [line.strip().strip("\x00") for line in text.splitlines() if line.strip().strip("\x00")]
        candidates = [name for name in names if "docker" not in name.lower()]
        return candidates[0] if candidates else None
    except (OSError, subprocess.SubprocessError):
        return None


_YARN_APP_PATTERNS = {"mapreduce": "firewatch-(grid|satellite|hourly)", "pig": "PigLatin", "spark": "FIREWATCH-360-PySpark"}


def _kill_yarn_apps(wsl_args: list[str], name: str) -> None:
    """Stop a timed-out stage's YARN applications so they stop holding the node's memory."""
    pattern = _YARN_APP_PATTERNS.get(name)
    if not pattern:
        return
    command = ("yarn application -list 2>/dev/null | grep -E " + shlex.quote(pattern)
               + " | awk '{print $1}' | xargs -r -n1 yarn application -kill")
    try:
        subprocess.run([*wsl_args, "--exec", "bash", "-lc", command], capture_output=True, timeout=120)
    except (OSError, subprocess.SubprocessError):
        pass


def _command(run_id: str, name: str, script: Path, args: list[str] | None = None,
             *, wait_for_cluster: bool = True) -> dict[str, Any]:
    env = os.environ.copy()
    env["FIREWATCH_RUN_ID"] = run_id
    _stage(run_id, name, "RUNNING", command=str(script.relative_to(ROOT)))
    try:
        timeout = int(env.get("FIREWATCH_STAGE_TIMEOUT", "1800"))
        if os.name == "nt":
            wsl = shutil.which("wsl.exe")
            if not wsl:
                raise RuntimeError("The Hadoop/Pig/Spark phases require the configured WSL2/Linux environment")
            def wsl_path(path: Path) -> str:
                absolute = path.resolve()
                if not absolute.drive:
                    raise RuntimeError(f"Cannot map this Windows path into WSL: {absolute}")
                return "/mnt/" + absolute.drive[0].lower() + absolute.as_posix()[2:]
            forwarded = {key: env[key] for key in ("FIREWATCH_RUN_ID", "FIREWATCH_HDFS_ROOT", "FIREWATCH_HDFS_URI",
                         "HADOOP_CONF_DIR", "SPARK_HOME", "PYSPARK_PYTHON", "FIREWATCH_SPARK_OUTPUT",
                         "FIREWATCH_SPARK_GRID_RESOLUTION", "FIREWATCH_SPARK_MIN_ANOMALY_COUNT",
                         "FIREWATCH_SPARK_DRIVER_MEMORY", "FIREWATCH_SPARK_EXECUTOR_MEMORY", "FIREWATCH_SPARK_EXECUTORS",
                         "FIREWATCH_SPARK_EXECUTOR_CORES", "FIREWATCH_SPARK_SHUFFLE_PARTITIONS",
                         "FIREWATCH_SPARK_YARN_ARCHIVE") if env.get(key)}
            # Hadoop's CLI cannot handle the space in paths like "FIREWATCH 360"
            # (local -put/-get reject them), so a space-free bind mount is used
            # when one is configured in WSL.
            project_root = os.environ.get("FIREWATCH_WSL_PROJECT_ROOT", "").strip().rstrip("/")
            temporary_project_root = not project_root
            if project_root:
                root_path = project_root
                script_path = project_root + "/" + script.relative_to(ROOT).as_posix()
            else:
                root_path = "/tmp/firewatch-" + uuid.uuid4().hex
                script_path = root_path + "/" + script.relative_to(ROOT).as_posix()
            command = ""
            if temporary_project_root:
                command += "trap 'rm -f -- " + root_path + "' EXIT; "
                command += "ln -s " + shlex.quote(wsl_path(ROOT)) + " " + shlex.quote(root_path) + " && "
            command += "cd " + shlex.quote(root_path) + " && "
            # The WSL distribution restarts per session; systemd brings HDFS/YARN
            # back but the NameNode needs time to leave safe mode.
            # Checked once per run (by the HDFS stage): each probe starts a JVM,
            # and the stage runners repeat their own YARN preflight anyway.
            if wait_for_cluster:
                command += ("ready=0; for _ in $(seq 1 90); do "
                            "if hdfs dfsadmin -safemode get 2>/dev/null | grep -q 'Safe mode is OFF'; then ready=1; break; fi; "
                            "sleep 2; done; "
                            "if [ \"$ready\" -ne 1 ]; then echo 'HDFS did not leave safe mode within 180 seconds' >&2; exit 1; fi && ")
                command += ("ready=0; for _ in $(seq 1 60); do "
                            "if yarn node -list -all 2>/dev/null | grep -q RUNNING; then ready=1; break; fi; "
                            "sleep 2; done; "
                            "if [ \"$ready\" -ne 1 ]; then echo 'YARN has no RUNNING worker nodes after 120 seconds' >&2; exit 1; fi && ")
            wsl_venv = root_path + "/.venv-spark"
            if (ROOT / ".venv-spark").exists():
                command += "export PATH=" + shlex.quote(wsl_venv + "/bin") + ":$PATH && "
            command += "env "
            command += " ".join(shlex.quote(f"{key}={value}") for key, value in forwarded.items())
            command += " python3 " + shlex.quote(script_path)
            command += " " + " ".join(shlex.quote(str(value)) for value in (args or []))
            wsl_args = [wsl]
            distro = _wsl_distro(wsl)
            if distro:
                wsl_args += ["-d", distro]
            try:
                proc = subprocess.run([*wsl_args, "--exec", "bash", "-lc", command], cwd=ROOT,
                                      capture_output=True, text=True, timeout=timeout)
            except subprocess.TimeoutExpired as exc:
                _kill_yarn_apps(wsl_args, name)
                raise RuntimeError(
                    f"The {name} stage did not finish within {timeout} seconds and its YARN jobs were stopped. "
                    "Jobs stuck in ACCEPTED or at 0% usually mean YARN has too little memory: run "
                    "scripts/tune-cluster.sh in WSL (see docs/HADOOP_SETUP.md)."
                ) from exc
        else:
            proc = subprocess.run([sys.executable, str(script), *(args or [])], cwd=ROOT, env=env,
                                  capture_output=True, text=True, timeout=timeout)
        # Parse the whole output: a runner's record can be longer than the error excerpt.
        parsed = _last_json_object(proc.stdout)
        stdout = proc.stdout[-12000:]
        if proc.returncode:
            stderr = proc.stderr or ""
            if "execvpe(bash)" in stderr or "execvpe(/bin/bash)" in stderr:
                raise RuntimeError(
                    "WSL could not start bash in the selected distribution. Set FIREWATCH_WSL_DISTRO to a "
                    "working Linux distribution listed by 'wsl -l -v' (Docker Desktop images have no bash) "
                    f"or configure one via docs/HADOOP_SETUP.md. Original error: {_safe(stderr)}"
                )
            detail = parsed.get("error_message") or parsed.get("error") or stderr
            jobs = parsed.get("jobs")
            if not detail and isinstance(jobs, dict):
                failures = [(job_name, job.get("error") or job.get("error_message"))
                            for job_name, job in jobs.items()
                            if isinstance(job, dict) and job.get("status") == "FAILED"]
                if failures:
                    def concise(error: Any) -> str:
                        lines = str(error).splitlines()
                        cause = next((line.strip() for line in lines if "Exception:" in line or "Error:" in line), None)
                        return (cause or (lines[0].strip() if lines else "Job failed"))[:600]
                    unique_errors = list(dict.fromkeys(concise(error) for _, error in failures if error))
                    detail = "; ".join(unique_errors) or ", ".join(name for name, _ in failures) + " failed"
                    if len(failures) > 1:
                        detail = f"{len(failures)} jobs failed: {detail}"
            raise RuntimeError(_safe(str(detail or stdout or f"exit code {proc.returncode}")))
        return parsed
    except Exception as exc:
        _stage(run_id, name, "FAILED", error=_safe(str(exc)))
        now = datetime.now(timezone.utc)
        child_manifest = {
            "mapreduce": ("hadoop", "run-manifest.json", "status", "completed_at", "error"),
            "pig": ("pig", "run-manifest.json", "execution_status", "completion_time", "error_message"),
            "spark": ("spark", "run-manifest.json", "execution_status", "completion_time", "error_message"),
        }.get(name)
        if child_manifest:
            directory, filename, status_key, completion_key, error_key = child_manifest
            _fail_orphaned_child_manifest(directory, filename, run_id, now,
                                          status_key, "RUNNING", "FAILED", completion_key, error_key)
        raise


async def execute(run_id: str, ingestion_service: IngestionService) -> None:
    DATA_ROOT.mkdir(parents=True, exist_ok=True)
    try:
        if LOCK.exists():
            lock_info = json.loads(LOCK.read_text(encoding="utf-8"))
            if lock_info.get("run_id") != run_id:
                raise RuntimeError("A different FIREWATCH pipeline execution owns the active lock")
        else:
            with LOCK.open("x", encoding="utf-8") as lock:
                lock.write(json.dumps({"run_id": run_id, "pid": os.getpid(), "started_at": datetime.now(timezone.utc).isoformat()}))
        _update(run_id, lambda run: run.update(overall_status="RUNNING"))
        current = get_run(run_id)
        if current["stages"]["nasa_ingestion"]["status"] != "REUSED":
            _stage(run_id, "nasa_ingestion", "RUNNING")
            try:
                collected = await ingestion_service.run_collection(wait_for_existing=True)
                ingestion_status = "SUCCEEDED" if collected.get("status") == "success" else "PARTIALLY_COMPLETED"
                _stage(run_id, "nasa_ingestion", ingestion_status, result=collected,
                       collection_time=collected.get("finished_at"), source_datasets=collected.get("sources_succeeded", []),
                       input_path=collected.get("raw_input_files", []), software_version=None,
                       manifest_path=str(BACKEND_ROOT / "data" / "firewatch.db"),
                       record_count=int(collected.get("inserted_count", 0)) + int(collected.get("existing_count", 0)))
            except Exception as exc:
                _stage(run_id, "nasa_ingestion", "FAILED", error=_safe(str(exc)))
                raise RuntimeError(f"NASA ingestion failed: {_safe(str(exc))}") from exc

        # The upload command is content-hash idempotent; retries do not duplicate HDFS files.
        if get_run(run_id)["stages"]["hdfs"]["status"] == "REUSED":
            uploaded = get_run(run_id)["stages"]["hdfs"].get("result", {})
        else:
          try:
            uploaded = await asyncio.to_thread(_command, run_id, "hdfs", ROOT / "bigdata" / "hadoop-mapreduce" / "scripts" / "upload_landing.py",
                                               ["--root", os.environ.get("FIREWATCH_HDFS_ROOT", "/firewatch")])
            if int(uploaded.get("files_discovered", 0)) < 1:
                raise RuntimeError("No normalized FIRMS landing CSV files were available for HDFS upload")
            _stage(run_id, "hdfs", "SUCCEEDED", result=uploaded,
                   input_path=str(BACKEND_ROOT / "data" / "landing" / "firms"),
                   output_path=(uploaded.get("hdfs_root", "/firewatch").rstrip("/") + "/landing/firms"), software_version=None,
                   manifest_path=(uploaded.get("hdfs_root", "/firewatch").rstrip("/") + "/metadata/manifests/hdfs_upload_manifest.jsonl"))
          except Exception as exc:
            _stage(run_id, "hdfs", "FAILED", error=_safe(str(exc)))
            raise RuntimeError(f"HDFS ingestion failed: {_safe(str(exc))}") from exc

        # These branches consume the same completed HDFS upload, so run them at
        # the same time. Spark still waits for Pig's clean-output manifest.
        mapreduce_reused = get_run(run_id)["stages"]["mapreduce"]["status"] == "REUSED"
        pig_reused = get_run(run_id)["stages"]["pig"]["status"] == "REUSED"
        # If HDFS was reused from an earlier run, nothing has checked the cluster yet.
        wait_for_cluster = get_run(run_id)["stages"]["hdfs"]["status"] == "REUSED"
        upload_counts = ["--uploaded-files", str(uploaded.get("files_uploaded", 0)),
                         "--uploaded-records", str(uploaded.get("records_uploaded", 0))]

        def record_mapreduce(mr: dict[str, Any]) -> None:
            _stage(run_id, "mapreduce", "SUCCEEDED", result=mr, technology_run_id=mr.get("run_id"), input_path=mr.get("input_path"),
                   output_path={name: job.get("hdfs_output") for name, job in mr.get("jobs", {}).items()}, software_version=mr.get("hadoop_version"),
                   manifest_path=str(BACKEND_ROOT / "data" / "hadoop" / "run-manifest.json"), record_count=mr.get("output_records"))
            _update(run_id, lambda run: run["stages"]["hdfs"].update(software_version=mr.get("hadoop_version")))

        def record_pig(pig: dict[str, Any]) -> None:
            _stage(run_id, "pig", "SUCCEEDED", result=pig, technology_run_id=pig.get("run_id"), input_path=pig.get("input_hdfs_path"),
                   output_path=pig.get("output_hdfs_path"), software_version=pig.get("pig_version"),
                   manifest_path=str(BACKEND_ROOT / "data" / "pig" / "run-manifest.json"), record_count=pig.get("valid_record_count"))
            if not get_run(run_id)["stages"]["hdfs"].get("software_version"):
                _update(run_id, lambda run: run["stages"]["hdfs"].update(software_version=pig.get("hadoop_version")))

        async def run_branch(name: str, script: Path, record, args: list[str] | None = None) -> None:
            # Recorded as soon as this branch ends, so its time excludes the other one.
            record(await asyncio.to_thread(_command, run_id, name, script, args, wait_for_cluster=wait_for_cluster))

        mapreduce_task = None if mapreduce_reused else run_branch(
            "mapreduce", ROOT / "bigdata" / "hadoop-mapreduce" / "scripts" / "run_mapreduce.py", record_mapreduce, upload_counts)
        pig_task = None if pig_reused else run_branch(
            "pig", ROOT / "bigdata" / "pig" / "runner" / "run_pig_pipeline.py", record_pig)
        branches = [task for task in (mapreduce_task, pig_task) if task]
        # On a machine short of memory the two branches slow each other down more
        # than they save, so they can be run one after the other.
        if os.environ.get("FIREWATCH_PARALLEL_BRANCHES", "true").strip().lower() in {"0", "false", "no"}:
            outcomes = [(await asyncio.gather(branch, return_exceptions=True))[0] for branch in branches]
        else:
            outcomes = await asyncio.gather(*branches, return_exceptions=True)
        outcome_iter = iter(outcomes)
        mr_error = None if mapreduce_reused else next(outcome_iter)
        pig_error = None if pig_reused else next(outcome_iter)
        for name, error in (("mapreduce", mr_error), ("pig", pig_error)):
            if error is not None:
                _update(run_id, lambda run: run["error_details"].append({"stage": name, "error": _safe(str(error))}))
        mapreduce_ok = mr_error is None
        pig_ok = pig_error is None
        if not pig_ok:
            _stage(run_id, "spark", "SKIPPED", reason="Spark requires a successful Pig clean-output manifest")
        elif get_run(run_id)["stages"]["spark"]["status"] != "REUSED":
            try:
                spark = await asyncio.to_thread(_command, run_id, "spark", ROOT / "bigdata" / "spark" / "runner" / "spark_runner.py", ["--run-id", run_id],
                                                wait_for_cluster=wait_for_cluster and pig_reused)
                _stage(run_id, "spark", "SUCCEEDED", result=spark, technology_run_id=spark.get("run_id"),
                       input_path=spark.get("input_hdfs_path"), output_path=spark.get("output_hdfs_path"),
                       software_version=spark.get("spark_version"), manifest_path=str(BACKEND_ROOT / "data" / "spark" / "run-manifest.json"),
                       record_count=spark.get("output_record_count"))
            except Exception as exc:
                _update(run_id, lambda run: run["error_details"].append({"stage": "spark", "error": _safe(str(exc))}))

        doc = _read()
        result = next(r for r in doc["runs"] if r["run_id"] == run_id)
        states = {k: v["status"] for k, v in result["stages"].items()}
        complete = all(states.get(k) in {"SUCCEEDED", "REUSED"} for k in ("nasa_ingestion", "hdfs", "mapreduce", "pig", "spark"))
        any_done = any(v in {"SUCCEEDED", "REUSED"} for v in states.values())
        result_status = "SUCCESS" if complete else ("PARTIALLY_COMPLETED" if any_done else "FAILED")
        if not mapreduce_ok and pig_ok:
            result["error_details"].append({"stage": "mapreduce", "error": "MapReduce did not complete; Pig and Spark continued independently."})
        result["input_record_count"] = result["stages"].get("nasa_ingestion", {}).get("record_count")
        result["output_record_count"] = result["stages"].get("spark", {}).get("result", {}).get("output_record_count")
        result["final_output_path"] = result["stages"].get("spark", {}).get("output_path")
        finished = datetime.now(timezone.utc)
        start = datetime.fromisoformat(result["start_time"])
        _update(run_id, lambda r: r.update(overall_status=result_status, completion_time=finished.isoformat(), duration_seconds=round((finished-start).total_seconds(), 3), current_stage="COMPLETE"))
    except Exception as exc:
        finished = datetime.now(timezone.utc)
        failed_run = get_run(run_id) or {}
        started = datetime.fromisoformat(failed_run["start_time"]) if failed_run.get("start_time") else finished
        _update(run_id, lambda run: run.update(overall_status="FAILED", completion_time=finished.isoformat(), duration_seconds=round((finished-started).total_seconds(), 3),
                                                current_stage=run.get("current_stage", "UNKNOWN"),
                                                error_details=run.get("error_details", []) + [{"stage": run.get("current_stage"), "error": _safe(str(exc))}]))
        # Downstream work not attempted is explicitly recorded.
        run = get_run(run_id)
        stage_order = ("hdfs", "mapreduce", "pig", "spark")
        reached = run.get("current_stage", "").lower()
        order = ["nasa_ingestion", *stage_order]
        try:
            index = order.index(reached)
        except ValueError:
            index = 0
        for name in order[index + 1:]:
            if run["stages"].get(name, {}).get("status") == "QUEUED":
                _stage(run_id, name, "SKIPPED", reason=f"Prerequisite stage {reached} failed")
                run = get_run(run_id)
        _update(run_id, lambda value: value.update(current_stage=reached.upper()))
    finally:
        try:
            lock_info = json.loads(LOCK.read_text(encoding="utf-8"))
            if lock_info.get("run_id") == run_id:
                LOCK.unlink()
        except (OSError, json.JSONDecodeError):
            pass


def list_runs() -> list[dict[str, Any]]:
    return list(reversed(_read().get("runs", [])))


def get_run(run_id: str) -> dict[str, Any] | None:
    return next((r for r in _read().get("runs", []) if r.get("run_id") == run_id), None)


def status() -> dict[str, Any]:
    _recover_abandoned_run()
    runs = list_runs()
    return {"latest": runs[0] if runs else None, "active": LOCK.exists()}


def lineage(run_id: str) -> dict[str, Any] | None:
    run = get_run(run_id)
    if run is None:
        return None
    stages = run.get("stages", {})
    return {"run_id": run_id, "status": run.get("overall_status"), "nodes": [
        {"stage": name, "status": stage.get("status"), "execution_id": stage.get("technology_run_id") or stage.get("execution_id"),
         "input_path": stage.get("input_path"), "output_path": stage.get("output_path"),
         "record_count": stage.get("record_count"), "processing_time": stage.get("completion_time") or stage.get("collection_time"),
         "duration_seconds": stage.get("duration_seconds"),
         "software_version": stage.get("software_version"), "manifest_path": stage.get("manifest_path")}
        for name, stage in stages.items()], "manifests": {"hadoop": run.get("hadoop_manifest_path"), "pig": run.get("pig_manifest_path"), "spark": run.get("spark_manifest_path")}}
