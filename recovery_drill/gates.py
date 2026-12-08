"""切回条件推导：发布指针 + 数据库检查点 + 业务对账 三信号合取。

关键原则：
* 存活探测（/health=200）只作为“进程可达”的旁证记录，绝不参与 cutback_allowed；
* 三个门限全部 PASS 才允许切回；任一 FAIL 都给出可审计的原因与证据；
* 人工裁决只有在已记录且已执行（applied）时才覆盖对账类 manual 项。
"""
from __future__ import annotations

from typing import Any

from .config import SERVICES


def gate_release(pointer: dict[str, Any], release_evidence: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """G1 发布指针：原站每个业务域加载的发布必须与权威指针一致且 schema/epoch 兼容。"""
    reasons: list[str] = []
    per_service: dict[str, Any] = {}
    pointer_release = pointer.get("release_id") or pointer.get("pointer")
    pointer_schema = int(pointer.get("schema_version", 0))
    pointer_epoch = int(pointer.get("epoch", 0))

    for spec in SERVICES:
        key = spec.key
        ev = release_evidence.get(key, {})
        origin = ev.get("origin", {})
        reachable = bool(origin) and origin.get("release_id") is not None
        row_reasons: list[str] = []
        if not reachable:
            row_reasons.append("origin_unreachable_or_no_state")
        else:
            loaded = origin.get("release_id")
            schema = int(origin.get("schema_version", 0))
            epoch = int(origin.get("pointer_epoch", 0))
            if loaded != pointer_release:
                row_reasons.append(
                    f"release_mismatch: origin={loaded!r} != pointer={pointer_release!r}"
                )
            if schema < pointer_schema:
                row_reasons.append(
                    f"schema_too_old: origin_schema={schema} < pointer_schema={pointer_schema}"
                )
            if epoch < pointer_epoch:
                row_reasons.append(
                    f"pointer_epoch_stale: origin_epoch={epoch} < pointer_epoch={pointer_epoch}"
                )
        per_service[key] = {
            "reachable": reachable,
            "origin_release": origin.get("release_id"),
            "origin_schema": origin.get("schema_version"),
            "origin_epoch": origin.get("pointer_epoch"),
            "reasons": row_reasons,
        }
        reasons.extend(f"{key}: {r}" for r in row_reasons)

    return {
        "name": "release_pointer",
        "ok": not reasons,
        "status": "PASS" if not reasons else "FAIL",
        "pointer": {
            "release_id": pointer_release,
            "schema_version": pointer_schema,
            "epoch": pointer_epoch,
        },
        "per_service": per_service,
        "reasons": reasons,
        "evidence": "control/release-pointer.json + GET /<svc>/admin/state(origin)",
        "rule": "origin 加载版本 == 发布指针版本，且 schema_version/pointer_epoch 不落后",
    }


def gate_checkpoint(checkpoint_evidence: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """G2 数据库检查点：原站写日志的 write_id 集合必须覆盖恢复站全部已提交写入，
    且原站检查点标记与库内头部一致（WAL checkpoint 成功）。"""
    reasons: list[str] = []
    per_service: dict[str, Any] = {}

    for spec in SERVICES:
        key = spec.key
        ev = checkpoint_evidence.get(key, {})
        origin = ev.get("origin", {})
        recovery = ev.get("recovery", {})
        o_ids = set(origin.get("write_ids", []))
        r_ids = set(recovery.get("write_ids", []))
        missing = sorted(r_ids - o_ids)

        marker = origin.get("marker") or {}
        head_seq = int(origin.get("head_seq", 0))
        marker_seq = int(marker.get("seq", -1)) if marker else -1
        marker_ok = bool(marker) and marker_seq == head_seq and "busy=0" in str(marker.get("wal_checkpoint", ""))

        row_reasons: list[str] = []
        if missing:
            row_reasons.append(f"missing_recovery_write_ids={len(missing)}: {missing[:5]}")
        if not marker_ok:
            row_reasons.append(
                f"checkpoint_marker_invalid: marker_seq={marker_seq} head_seq={head_seq} "
                f"wal={marker.get('wal_checkpoint') if marker else None}"
            )
        per_service[key] = {
            "origin_head_seq": head_seq,
            "recovery_head_seq": int(recovery.get("head_seq", 0)),
            "origin_write_count": len(o_ids),
            "recovery_write_count": len(r_ids),
            "missing_write_ids": missing,
            "marker": marker,
            "marker_ok": marker_ok,
            "reasons": row_reasons,
        }
        reasons.extend(f"{key}: {r}" for r in row_reasons)

    return {
        "name": "db_checkpoint",
        "ok": not reasons,
        "status": "PASS" if not reasons else "FAIL",
        "per_service": per_service,
        "reasons": reasons,
        "evidence": "state/{origin,recovery}/<svc>.db write_log + checkpoints/origin/<svc>.json",
        "rule": "原站已重放/接收恢复站全部 write_id，且 SQLite WAL 检查点标记追平库内头部",
    }


def gate_reconciliation(recon: dict[str, Any], decisions: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """G3 业务对账：无未处理的 blocking 差异；manual 项必须有已执行的人工裁决。"""
    decisions = decisions or []
    decided_keys = {
        d.get("manual_key") or f"{d.get('service')}:{d.get('biz_key')}": d
        for d in decisions
        if d.get("applied", False)
    }
    reasons: list[str] = []
    uncovered_manual: list[str] = []
    per_service: dict[str, Any] = {}

    for svc_result in recon.get("services", []):
        key = svc_result["service"]
        blocking_open: list[dict[str, Any]] = []
        manual_open: list[dict[str, Any]] = []
        for f in svc_result.get("findings", []):
            if f["severity"] == "blocking":
                blocking_open.append(f)
            if f["requires_manual"]:
                dec = decided_keys.get(f["manual_key"])
                if not dec:
                    manual_open.append(f)
        row_reasons = [f"{f['kind']}@{f['biz_key']}" for f in blocking_open]
        for f in manual_open:
            row_reasons.append(f"manual_decision_pending:{f['manual_key']}({f['kind']})")
            uncovered_manual.append(f["manual_key"])
        per_service[key] = {
            "counts": svc_result.get("counts"),
            "blocking_open": [
                {"kind": f["kind"], "biz_key": f["biz_key"], "id": f["id"]} for f in blocking_open
            ],
            "manual_open": [
                {"kind": f["kind"], "biz_key": f["biz_key"], "manual_key": f["manual_key"]}
                for f in manual_open
            ],
            "reasons": row_reasons,
        }
        reasons.extend(f"{key}: {r}" for r in row_reasons)

    return {
        "name": "business_reconciliation",
        "ok": not reasons,
        "status": "PASS" if not reasons else "FAIL",
        "totals": recon.get("totals"),
        "decisions_applied": sorted(decided_keys.keys()),
        "uncovered_manual_keys": sorted({m for m in uncovered_manual}),
        "per_service": per_service,
        "reasons": reasons,
        "evidence": "GET /admin/evidence 三方比对 -> reconciliation.json",
        "rule": "blocking 差异清零；同键异值/下游重复等人工项必须有已执行裁决",
    }


def evaluate_cutback(
    *,
    pointer: dict[str, Any],
    release_evidence: dict[str, dict[str, Any]],
    checkpoint_evidence: dict[str, dict[str, Any]],
    recon: dict[str, Any],
    decisions: list[dict[str, Any]] | None = None,
    liveness: dict[str, Any] | None = None,
    trigger: str = "",
    elapsed_s: float | None = None,
) -> dict[str, Any]:
    """汇总三信号，产出切回判定。liveness 仅附带记录，不参与判定。"""
    g_release = gate_release(pointer, release_evidence)
    g_checkpoint = gate_checkpoint(checkpoint_evidence)
    g_recon = gate_reconciliation(recon, decisions)

    gates = {
        "release_pointer": g_release,
        "db_checkpoint": g_checkpoint,
        "business_reconciliation": g_recon,
    }
    blockers = [r for g in gates.values() for r in g["reasons"]]
    allowed = all(g["ok"] for g in gates.values())

    return {
        "elapsed_s": elapsed_s,
        "trigger": trigger,
        # 存活探测证据：明确不作为完成条件
        "liveness": liveness or {},
        "liveness_used_as_gate": False,
        "gates": gates,
        "cutback_allowed": allowed,
        "blockers": blockers,
        "decision_rule": "cutback_allowed = G1.release AND G2.checkpoint AND G3.reconciliation",
    }


def collect_gate_evidence(topology) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """从运行中的拓扑采集 G1/G2 所需证据（每服务一份 origin/recovery evidence）。"""
    from .httpkit import get_json

    release_evidence: dict[str, dict[str, Any]] = {}
    checkpoint_evidence: dict[str, dict[str, Any]] = {}
    for spec in SERVICES:
        key = spec.key
        o_ev = get_json(f"{topology.ports.origin_url(key)}/admin/evidence", timeout=8)
        r_ev = get_json(f"{topology.ports.recovery_url(key)}/admin/evidence", timeout=8)
        release_evidence[key] = {"origin": o_ev, "recovery": r_ev}
        checkpoint_evidence[key] = {"origin": o_ev, "recovery": r_ev}
    return release_evidence, checkpoint_evidence
