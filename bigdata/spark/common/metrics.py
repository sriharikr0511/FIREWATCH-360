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
    count=int(df.count())
    df.write.mode("errorifexists").option("compression","snappy").parquet(path)
    return count

def write_json_summary(df: Any, path: str, limit: int = 1000) -> int:
    summary=df.limit(limit).coalesce(1)
    count=int(summary.count())
    summary.write.mode("errorifexists").json(path)
    return count
