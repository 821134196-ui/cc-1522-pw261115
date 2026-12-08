"""事件/门限评估记录器：同时记录墙钟时间与相对演练起点的单调时钟秒数。"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def wall_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class Recorder:
    """把演练事件与门限评估追加写成 JSONL，供报告与审计使用。"""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("a", encoding="utf-8")
        self.t0 = time.monotonic()
        self._seq = 0

    def elapsed(self) -> float:
        return round(time.monotonic() - self.t0, 3)

    def event(self, phase: str, event: str, **data: Any) -> dict[str, Any]:
        self._seq += 1
        rec = {
            "seq": self._seq,
            "wall": wall_now(),
            "elapsed_s": self.elapsed(),
            "phase": phase,
            "event": event,
            **data,
        }
        self._fh.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
        self._fh.flush()
        return rec

    def record_jsonl(self, filename: str, record: dict[str, Any]) -> dict[str, Any]:
        path = self.path.parent / filename
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
        return record

    def close(self) -> None:
        try:
            self._fh.close()
        except Exception:
            pass
