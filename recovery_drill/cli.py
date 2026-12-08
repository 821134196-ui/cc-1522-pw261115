"""命令行入口：python3 -m recovery_drill.cli run --mode all|gated|direct"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from pathlib import Path

from .config import RUNS_ROOT, REPO_ROOT, new_run_id
from .drill import create_run_dir, run_mode
from .report import write_report


def _update_latest(run_dir: Path) -> None:
    latest = RUNS_ROOT / "latest"
    try:
        if latest.is_symlink() or latest.exists():
            latest.unlink()
    except FileNotFoundError:
        pass
    try:
        latest.symlink_to(run_dir.name, target_is_directory=True)
    except OSError:
        # 某些文件系统不支持符号链接：退化为写一个指针文件
        latest.write_text(str(run_dir), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="recovery_drill",
        description="本机三个替身服务的恢复演练工具（指针/检查点/对账三信号推导切回）",
    )
    sub = parser.add_subparsers(dest="cmd")
    run_p = sub.add_parser("run", help="执行演练")
    run_p.add_argument("--mode", choices=["all", "gated", "direct"], default="all",
                       help="all=规范演练+直接切回对照（默认）")
    run_p.add_argument("--run-id", default=None, help="自定义运行 ID（默认时间戳）")
    args = parser.parse_args(argv)

    if args.cmd not in (None, "run"):
        parser.print_help()
        return 2

    run_id = args.run_id or new_run_id()
    run_dir = create_run_dir(run_id)
    print(f"[drill] run dir: {run_dir}")

    gated_result = None
    direct_result = None
    try:
        if args.mode in ("all", "gated"):
            print("[drill] === 模式 gated：三信号门控的规范恢复演练 ===")
            gated_result = run_mode("gated", run_dir)
            print(f"[drill] gated 完成：status={gated_result.get('status')} "
                  f"可切回锚点={gated_result.get('anchors', {}).get('cutback_eligible')}s")
        if args.mode in ("all", "direct"):
            print("[drill] === 模式 direct：仅存活探测的直接切回对照 ===")
            direct_result = run_mode("direct", run_dir)
            print(f"[drill] direct 完成：status={direct_result.get('status')} "
                  f"直切锚点={direct_result.get('anchors', {}).get('naive_cutback_executed')}s")
    except Exception as exc:  # noqa: BLE001
        print(f"[drill][FATAL] 演练失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        print(f"[drill] 已保留现场: {run_dir}", file=sys.stderr)
        return 1

    if args.mode == "all":
        comp_path, report_path = write_report(run_dir, gated_result, direct_result)
        _update_latest(run_dir)
        canonical = REPO_ROOT / "DRILL_REPORT.md"
        shutil.copyfile(report_path, canonical)
        print(f"[drill] 对照结果: {comp_path}")
        print(f"[drill] 报告: {report_path}")
        print(f"[drill] 最新报告副本: {canonical}")
        comparison = json.loads(comp_path.read_text(encoding="utf-8"))
        print("[drill] " + comparison["headline"])
    elif args.mode == "gated":
        # 单模式也出一份报告（无对照）
        from .report import render_report

        report_path = run_dir / "gated" / "DRILL_REPORT.md"
        report_path.write_text(render_report(run_dir, gated_result, None, None), encoding="utf-8")
        shutil.copyfile(report_path, REPO_ROOT / "DRILL_REPORT.md")
        print(f"[drill] 报告: {report_path}")
    else:
        from .report import render_report

        report_path = run_dir / "direct" / "DRILL_REPORT.md"
        report_path.write_text(render_report(run_dir, None, direct_result, None), encoding="utf-8")
        shutil.copyfile(report_path, REPO_ROOT / "DRILL_REPORT.md")
        print(f"[drill] 报告: {report_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
