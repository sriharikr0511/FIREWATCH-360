from __future__ import annotations
from dataclasses import asdict, dataclass, field
from typing import Any

@dataclass
class JobMetrics:
    name: str
    status: str = "RUNNING"
    output_record_count: int = 0
    anomaly_count: int = 0
    hotspot_count: int = 0
    outputs: dict[str, int] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]: return asdict(self)

def write_parquet(df: Any, path: str) -> int:
    df.write.mode("errorifexists").option("compression","snappy").parquet(path)
    # Count what was written (answered from Parquet metadata) rather than
    # running the whole query a second time.
    return int(df.sparkSession.read.parquet(path).count())

def write_json_summary(df: Any, path: str, limit: int = 1000) -> None:
    df.limit(limit).coalesce(1).write.mode("errorifexists").json(path)
