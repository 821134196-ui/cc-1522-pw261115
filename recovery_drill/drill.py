"""单模式演练执行：组装 Drill、运行场景、写 summary.json、保证进程清理。"""
from __future__ import annotations

import json
import traceback
from pathlib import Path
from typing import Any

from .config import RUNS_ROOT, new_run_id
from .scenario import Drill, run_direct, run_gated
from .util import wall_now


def run_mode(mode: str, run_dir: Path) -> dict[str, Any]:
    mode_dir = Path(run_dir) / mode
    d = Drill(mode_dir, mode)
    result: dict[str, Any] = {"mode": mode, "started_wall": wall_now(), "run_dir": str(mode_dir)}
    try:
        if mode == "gated":
            flow = run_gated(d)
        elif mode == "direct":
            flow = run_direct(d)
        else:
            raise ValueError(f"unknown mode {mode}")
        result.update(flow)
        result["finished_wall"] = wall_now()
        result["status"] = "ok"
    except Exception as exc:  # noqa: BLE001 - 演练失败也要留痕并清理
        result["status"] = "error"
        result["error"] = f"{type(exc).__name__}: {exc}"
        result["traceback"] = traceback.format_exc()
        try:
            d.rec.event("fatal", "drill", "drill failed", error=result["error"],
                        traceback=result["traceback"][-2000:])
        except Exception:
            pass
        raise
    finally:
        # 无论成功失败都停止本机全部子进程
        try:
            d.topo.stop_all()
        finally:
            d.rec.close()
        summary_path = mode_dir / "summary.json"
        summary_path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
        )
    return result


def create_run_dir(run_id: str | None = None) -> Path:
    run_id = run_id or new_run_id()
    run_dir = RUNS_ROOT / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_dir
