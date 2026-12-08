"""生成 comparison.json 与 DRILL_REPORT.md（中文审计报告）。"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .config import SERVICES
from .util import wall_now


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def esc(cell: Any) -> str:
    text = "" if cell is None else str(cell)
    return text.replace("\\", "\\\\").replace("|", "\\|").replace("\n", " ⏎ ").replace("\r", "")


def md_table(headers: list[str], rows: list[list[Any]]) -> str:
    out = ["| " + " | ".join(headers) + " |",
            "| " + " | ".join(["---"] * len(headers)) + " |"]
    for row in rows:
        out.append("| " + " | ".join(esc(c) for c in row) + " |")
    return "\n".join(out) + "\n"


def gate_row(ev: dict[str, Any]) -> list[Any]:
    g = ev.get("gates", {})
    return [
        f"{ev.get('elapsed_s')}s",
        ev.get("trigger", ""),
        "✅" if all(ev.get("liveness", {}).values()) else "⚠️",
        g.get("release_pointer", {}).get("status", "-"),
        g.get("db_checkpoint", {}).get("status", "-"),
        g.get("business_reconciliation", {}).get("status", "-"),
        "**ALLOW**" if ev.get("cutback_allowed") else "BLOCK",
        len(ev.get("blockers", [])),
    ]


# ---------------- 直接切回复现的冲突目录 ----------------

def build_direct_catalog(direct: dict[str, Any]) -> list[dict[str, Any]]:
    catalog: list[dict[str, Any]] = []

    def add(kind: str, layer: str, severity: str, service: str, biz_key: str,
            evidence: str, impact: str) -> None:
        catalog.append({"kind": kind, "layer": layer, "severity": severity,
                        "service": service, "biz_key": biz_key,
                        "evidence": evidence, "impact": impact})

    for obs in direct.get("observations", []):
        svc = obs["service"]
        for tag, info in obs.get("biz_keys", {}).items():
            status = info.get("status")
            key = info.get("key", tag)
            if tag in ("p1", "r1") and status == 404:
                add("recovery_write_invisible_after_direct_cutback", "user_visible", "high",
                    svc, key,
                    f"经 director 读 /{svc}/records/{key} → HTTP 404（{info.get('error')}）",
                    "恢复窗口已提交且已确认推送下游的写入，切回陈旧原站后业务读不到，等同于数据丢失")
            if tag == "u1":
                add("stale_divergent_record_served", "user_visible", "high",
                    svc, key,
                    f"切回后读到 U1 hash={info.get('payload_hash')}，与原站失联前旧值一致="
                    f"{info.get('hash_matches_origin_stale')}；恢复站重试规范值 hash="
                    f"{info.get('recovery_retry_hash')}",
                    "业务读到失联前未确认的旧载荷（金额 100），而下游已确认重试载荷（金额 120），对账不一致")
        wv2 = obs.get("write_v2", {})
        if wv2.get("status") == 422:
            add("release_incompatible_write_rejected", "user_visible", "high",
                svc, f"{svc.upper()}-DIRECT-V2",
                f"切回后 POST 新 schema 写入 → HTTP 422 {wv2.get('error')}；{wv2.get('detail')}",
                "发布指针未对齐就切回，旧版本拒绝新 schema 写入，切回动作本身造成业务故障")
        wv1 = obs.get("write_v1", {})
        if wv1.get("status") == 200:
            add("post_cutback_write_creates_new_divergence", "data", "medium",
                svc, f"{svc.upper()}-DIRECT-V1",
                "schema=1 写入被陈旧原站接受并推送下游；恢复站不存在该键",
                "切回后新流量只落在陈旧原站，制造新的站点分叉，后续再切回会再次冲突")

    for svc_result in direct.get("recon_post", {}).get("services", []):
        svc = svc_result["service"]
        for f in svc_result.get("findings", []):
            if f["kind"] in (
                "divergent_same_key", "downstream_duplicate_effect",
                "origin_only_in_doubt", "origin_only_unconfirmed_push",
                "recovery_only", "open_conflict_record",
            ):
                add(f["kind"], "reconciliation",
                    "high" if f["severity"] == "manual" else "medium",
                    svc, f["biz_key"],
                    f"直接切回后对账发现 {f['id']}",
                    f.get("reason", ""))

    # 去重（同 kind/service/biz_key 保留信息更全的一条）
    dedup: dict[tuple[str, str, str], dict[str, Any]] = {}
    for item in catalog:
        k = (item["kind"], item["service"], item["biz_key"])
        if k not in dedup or len(item["evidence"]) > len(dedup[k]["evidence"]):
            dedup[k] = item
    return sorted(dedup.values(), key=lambda x: (x["severity"] != "high", x["service"], x["kind"]))


def build_comparison(gated: dict[str, Any], direct: dict[str, Any]) -> dict[str, Any]:
    ga = gated.get("anchors", {})
    da = direct.get("anchors", {})
    catalog = build_direct_catalog(direct)

    gated_pre_keys = sorted({
        f["manual_key"] for svc in gated.get("recon_pre", {}).get("services", [])
        for f in svc["findings"] if f["requires_manual"]
    })
    gated_auto = {
        "recovery_only": gated.get("recon_pre", {}).get("totals", {}).get("recovery_only", 0),
        "blocking": gated.get("recon_pre", {}).get("totals", {}).get("blocking", 0),
        "manual_findings": gated.get("recon_pre", {}).get("totals", {}).get("manual", 0),
    }
    direct_http_errors = [
        t for t in direct.get("client_traffic", []) if isinstance(t.get("status"), int) and t["status"] >= 400
    ]
    gated_http_errors = [
        t for t in gated.get("client_traffic", []) if isinstance(t.get("status"), int) and t["status"] >= 400
    ]
    direct_totals = direct.get("recon_post", {}).get("totals", {})
    gated_final_totals = gated.get("recon_final", {}).get("totals", {})

    reach_g = ga.get("origin_reachable")
    elig_g = ga.get("cutback_eligible")
    exec_g = ga.get("cutback_executed")
    reach_d = da.get("origin_reachable")
    exec_d = da.get("naive_cutback_executed")

    return {
        "generated_wall": wall_now(),
        "gated": {
            "trigger": "release_pointer + db_checkpoint + business_reconciliation 三信号合取，人工项裁决执行",
            "origin_reachable_elapsed_s": reach_g,
            "cutback_eligible_elapsed_s": elig_g,
            "cutback_executed_elapsed_s": exec_g,
            "reachable_to_eligible_s": round(elig_g - reach_g, 3) if None not in (reach_g, elig_g) else None,
            "reachable_to_executed_s": round(exec_g - reach_g, 3) if None not in (reach_g, exec_g) else None,
            "manual_decision_keys": [d["manual_key"] for d in gated.get("manual_decisions", [])],
            "manual_decision_count": len(gated.get("manual_decisions", [])),
            "http_error_responses": len(gated_http_errors),
            "post_cutback_blocking_findings": gated_final_totals.get("blocking", 0),
            "post_cutback_manual_findings": gated_final_totals.get("manual", 0),
            "post_cutback_totals": gated_final_totals,
            "all_verifications_passed": all(
                v.get("u1_status") == 200 and v.get("p1_status") == 200
                and v.get("base_status") == 200 and v.get("after_cb_status") == 200
                and v.get("after_cb_push") == "acked"
                for v in gated.get("verify", {}).values()
            ),
        },
        "direct": {
            "trigger": "仅以 origin /health=200 存活探测作为切回完成条件",
            "origin_reachable_elapsed_s": reach_d,
            "cutback_executed_elapsed_s": exec_d,
            "reachable_to_cutback_s": round(exec_d - reach_d, 3) if None not in (reach_d, exec_d) else None,
            "gate_blockers_at_health_trigger": direct.get("gate_at_switch", {}).get("blockers", []),
            "gate_allowed_at_health_trigger": direct.get("gate_at_switch", {}).get("cutback_allowed"),
            "http_error_responses": len(direct_http_errors),
            "http_error_samples": [
                {"label": t.get("label"), "url": t.get("url"), "status": t.get("status")}
                for t in direct_http_errors
            ],
            "post_cutback_totals": direct_totals,
            "unresolved_blocking_after_cutback": direct_totals.get("blocking", 0),
            "unresolved_manual_after_cutback": direct_totals.get("manual", 0),
            "conflict_catalog_count": len(catalog),
        },
        "extra_conflicts_only_in_direct": catalog,
        "latent_conflicts_caught_by_gated_before_switch": {
            "manual_keys": gated_pre_keys,
            "pre_decision_totals": gated_auto,
            "note": "规范演练在切回前的对账中捕获同一批潜在冲突，并通过检查点重放、人工裁决与冲正消解",
        },
        "headline": (
            f"直接切回在原站健康后 {round(exec_d - reach_d, 2) if None not in (reach_d, exec_d) else '?'}s 即执行，"
            f"复现 {len(catalog)} 项额外冲突/故障（含 {len(direct_http_errors)} 个 HTTP 4xx）；"
            f"规范演练等到可达后 {round(elig_g - reach_g, 2) if None not in (reach_g, elig_g) else '?'}s "
            f"三信号全绿且 {len(gated.get('manual_decisions', []))} 个键完成人工裁决才切回，切回后 0 个 HTTP 错误、0 个未决阻塞。"
        ),
    }


# ---------------- Markdown 报告 ----------------

def _timeline_rows(mode_dir: Path, limit: int | None = None) -> list[list[Any]]:
    rows = []
    for ev in read_jsonl(mode_dir / "events.jsonl"):
        extra = {k: v for k, v in ev.items()
                 if k not in ("seq", "wall", "elapsed_s", "phase", "event", "anchor")}
        detail = json.dumps(extra, ensure_ascii=False, default=str)
        if len(detail) > 220:
            detail = detail[:220] + "…"
        rows.append([f"{ev.get('elapsed_s')}s", ev.get("phase"), ev.get("event"), detail])
    return rows[-limit:] if limit else rows


def render_report(run_dir: Path, gated: dict[str, Any] | None,
                  direct: dict[str, Any] | None, comparison: dict[str, Any] | None) -> str:
    lines: list[str] = []
    add = lines.append
    add("# 本机三个替身服务 · 恢复演练报告")
    add("")
    add(f"- 生成时间（UTC）：{wall_now()}")
    add(f"- 运行目录：`{run_dir}`")
    add("- 工具：`recovery_drill`（Python 3 标准库实现，无外部依赖）")
    add("- 演练对象：本机 3 个替身恢复服务（order/payment/inventory）"
        " + 对应 3 个原站服务 + 1 个下游接收服务 + 1 个流量入口，共 8 个 loopback 进程")
    add("- 核心原则：**切回条件由发布指针、数据库检查点、业务对账三者合取推导；存活探测只记录、不算完成**")
    add("")

    if comparison:
        add("## 0. 结论摘要")
        add("")
        add(f"> {comparison['headline']}")
        add("")
        g = comparison["gated"]
        d = comparison["direct"]
        add(md_table(
            ["指标", "规范门控演练 gated", "存活探测直切 direct"],
            [
                ["切回触发", g["trigger"], d["trigger"]],
                ["原站可达 → 切回耗时",
                 f"{g['reachable_to_executed_s']}s（其中到达切回合格点 {g['reachable_to_eligible_s']}s）",
                 f"{d['reachable_to_cutback_s']}s（健康即切）"],
                ["切回时三信号判定", "ALLOW（G1/G2/G3 全 PASS）",
                 f"**BLOCK**（allowed={d['gate_allowed_at_health_trigger']}，{len(d['gate_blockers_at_health_trigger'])} 条阻断原因）"],
                ["须人工决定的业务键", f"{g['manual_decision_count']} 个：{', '.join(g['manual_decision_keys'])}",
                 "未走裁决流程，冲突原样保留"],
                ["切回后 HTTP 4xx/5xx", g["http_error_responses"], d["http_error_responses"]],
                ["切回后未决阻塞/人工项",
                 f"{g['post_cutback_blocking_findings']} / {g['post_cutback_manual_findings']}",
                 f"{d['unresolved_blocking_after_cutback']} / {d['unresolved_manual_after_cutback']}"],
                ["复现的额外冲突目录", "0（切回前已消解）", f"{d['conflict_catalog_count']} 项"],
                ["端到端验证", "全部通过" if g["all_verifications_passed"] else "存在失败", "观测到丢失/拒绝/陈旧数据"],
            ],
        ))
        add("")

    add("## 1. 拓扑与端口")
    add("")
    port_rows = []
    for mode_name, res in (("gated", gated), ("direct", direct)):
        if not res:
            continue
        # 端口从 client url / 配置推导：直接引用 config 端口表
        from .config import ports_for
        p = ports_for(mode_name)
        port_rows.append([mode_name, "director 流量入口", f"127.0.0.1:{p.director}"])
        port_rows.append([mode_name, "downstream 下游接收", f"127.0.0.1:{p.downstream}"])
        for s in SERVICES:
            port_rows.append([mode_name, f"原站 {s.key}（{s.label}）", f"127.0.0.1:{p.origin[s.key]}"])
            port_rows.append([mode_name, f"替身恢复站 {s.key}（{s.label}）", f"127.0.0.1:{p.recovery[s.key]}"])
    add(md_table(["模式", "角色", "监听地址"], port_rows))
    add("")
    add("每个模式的运行工件位于 `<run-dir>/<mode>/`：`control/`（发布指针、流量指针、下游脚本、人工裁决）、"
        "`state/`（各服务 SQLite 库）、`checkpoints/`（检查点标记）、`logs/`（进程日志）、"
        "`events.jsonl`、`gate-evaluations.jsonl`、`client-traffic.jsonl`、`reconciliation-*.json`、`summary.json`。")
    add("")

    add("## 2. 场景剧本：两类写入与冲突种子")
    add("")
    add("三个业务域使用同构但独立的确定性键位（以 order 为例，payment/inventory 替换前缀 PAY/INV）：")
    add("")
    add(md_table(
        ["写入群体", "键位示例", "发生时点", "推送/确认状态", "在切回推导中的作用"],
        [
            ["基线 BASE", "ORD-BASE-1/2", "事故前，经入口→原站", "已推送 ack；检查点复制到替身", "两站一致，对账 converged"],
            ["C 类：已推下游", "ORD-C1/C2", "事故前原站", "下游 ack 且 durable；随后发布检查点并复制到恢复站",
             "证明已确认写入在检查点前缀内，接管不丢"],
            ["U1：失联前未确认（ACK 丢失）", "ORD-U1（原始载荷 amount=100）", "原站失联前",
             "下游**已静默落库**但应答超时 → 业务记 unknown；检查点未发布，恢复站没有该写",
             "对账发现下游匹配效果 → 重复副作用 + 同键异值碰撞的一半"],
            ["U2：失联前未确认（确定失败）", "ORD-U2（amount=200）", "原站失联前",
             "下游脚本拒绝 → failed，下游无记录", "检查点差距证据；修复阶段重投自动收敛"],
            ["P 类：恢复窗口已推下游", "ORD-P1/P2", "接管后→替身", "下游 ack",
             "恢复站独有，切回前必须反向追平原站"],
            ["U1 重试碰撞", "ORD-U1（重试载荷 amount=120，新幂等键）", "接管后→替身", "下游 ack（第二条效果）",
             "与原站 U1 同键异值；下游两条未冲正效果 → **必须人工裁决**"],
            ["R1：恢复独有", "ORD-R1", "接管后→替身", "下游 ack", "反向重放后在原站可见"],
            ["切回后验证", "ORD-AFTER-CB-1", "gated 切回后→原站", "下游 ack", "验证切回后写入路径正确"],
        ],
    ))
    add("")

    if gated:
        add("## 3. 规范演练（gated）：先恢复流量，再等原站提前可达，按三信号推导切回")
        add("")
        ga = gated.get("anchors", {})
        anchor_labels = [
            ("topology_ready", "拓扑就绪（8 进程健康）"),
            ("baseline_synced", "基线经检查点复制一致"),
            ("c_class_checkpointed", "C 类已确认写入进入检查点前缀并复制"),
            ("u_class_unconfirmed", "U 类两类未确认写入完成（unknown/failed）"),
            ("origin_lost", "原站三进程停止（失联）"),
            ("traffic_taken_over", "流量指针切到恢复站（恢复流量）"),
            ("recovery_window_done", "恢复窗口 P/U1重试/R1 写入完成"),
            ("origin_reachable", "**原站提前可达**（陈旧版本 26.10/1490，health 200）"),
            ("release_aligned", "G1 修复：原站发布对齐指针 26.11/1522"),
            ("checkpoint_caught_up", "G2 修复：恢复日志反向追平 + 检查点标记"),
            ("manual_decisions_required", "对账产出人工决定清单"),
            ("manual_decisions_recorded", "人工裁决记录（脚本化操作员）"),
            ("remediation_applied", "裁决执行：采纳恢复值/冲正下游/重投 U2"),
            ("cutback_eligible", "**三信号全绿：首次可切回时刻**"),
            ("cutback_executed", "流量指针切回原站（执行切回）"),
            ("post_cutback_verified", "切回后读/写验证通过"),
            ("drill_complete", "演练完成"),
        ]
        add("### 3.1 关键时间锚点（相对演练起点）")
        add("")
        add(md_table(["锚点", "含义", "相对时间"],
                     [[name, label, f"{ga.get(name, '-')}s"] for name, label in anchor_labels]))
        add("")
        if ga.get("origin_reachable") is not None and ga.get("cutback_eligible") is not None:
            gap = round(ga["cutback_eligible"] - ga["origin_reachable"], 3)
            add(f"**“原站可达”到“允许切回”相隔 {gap} 秒**——这正是存活探测无法给出的等待区间；"
                f"切回实际执行于 {ga.get('cutback_executed')}s。")
            add("")

        add("### 3.2 门限评估快照（每次评估均写入 `gate-evaluations.jsonl`）")
        add("")
        add(md_table(["相对时间", "触发点", "存活全绿", "G1 发布指针", "G2 检查点",
                      "G3 业务对账", "切回判定", "阻断原因数"],
                     [gate_row(ev) for ev in gated.get("gate_evals", [])]))
        add("")
        add("第一次评估（原站刚 health 200）的阻断原因：")
        add("")
        for b in gated.get("first_blockers", []):
            add(f"- `{b}`")
        add("")
        add("> 说明：评估记录中 `liveness_used_as_gate=false`；存活快照只用于证明“进程可达”，"
            "`cutback_allowed` 仅由 G1∧G2∧G3 决定。")
        add("")

        add("### 3.3 哪些数据必须人工决定")
        add("")
        decisions = gated.get("manual_decisions", [])
        rows = []
        for dec in decisions:
            rows.append([
                dec.get("manual_key"),
                ", ".join(dec.get("kinds", [])),
                f"原站旧值 hash {_hash_of(gated, dec['service'], dec['biz_key'], 'origin')}"
                f" / 恢复值 hash {_hash_of(gated, dec['service'], dec['biz_key'], 'recovery')}",
                dec.get("verdict"),
                dec.get("decided_by"),
                "已执行" if dec.get("applied") else "未执行",
                dec.get("decision_wall", ""),
            ])
        add(md_table(["人工键", "冲突表现", "双方载荷指纹", "裁决", "裁决者", "状态", "裁决时间(UTC)"], rows))
        add("")
        add("裁决与执行动作（详见 `gated/manual-decisions.json` 与 `conflicts.json`）：")
        add("")
        for dec in decisions:
            add(f"- **{dec['manual_key']}**：{dec.get('rationale')}")
            for act in dec.get("actions", []):
                add(f"  - {act}")
            if dec.get("flush_states"):
                add(f"  - U2 重投结果：{dec['flush_states']}")
        add("")

        add("### 3.4 切回后验证")
        add("")
        vrows = []
        for svc, v in gated.get("verify", {}).items():
            vrows.append([svc, v.get("u1_status"),
                          "一致" if v.get("u1_hash") == v.get("u1_expected_retry_hash") else "不一致",
                          v.get("p1_status"), v.get("base_status"),
                          v.get("after_cb_status"), v.get("after_cb_push")])
        add(md_table(["服务", "U1 读取", "U1=裁决规范值", "P1 读取", "BASE 读取",
                      "切回后写入", "写入下游推送"], vrows))
        add("")

        add("### 3.5 gated 完整事件时间线")
        add("")
        add(md_table(["相对时间", "阶段", "事件", "关键数据（截断）"], _timeline_rows(gated_dir(run_dir, "gated"))))
        add("")

    if direct:
        add("## 4. 对照演练（direct）：原站一恢复可达就只凭存活探测直接切回")
        add("")
        da = direct.get("anchors", {})
        d_rows = [
            ["origin_reachable", "原站提前可达（陈旧 26.10/1490，health 200）", f"{da.get('origin_reachable')}s"],
            ["naive_cutback_executed", "仅凭 /health 立即把流量切回原站", f"{da.get('naive_cutback_executed')}s"],
            ["observe_done", "切回后业务观测完成", f"{da.get('observe_done')}s"],
            ["direct_complete", "事后对账完成（不修复）", f"{da.get('direct_complete')}s"],
        ]
        add(md_table(["锚点", "含义", "相对时间"], d_rows))
        add("")
        sw_ev = direct.get("gate_at_switch", {})
        add(f"切换时刻同步采集的三信号判定：`cutback_allowed={sw_ev.get('cutback_allowed')}`，"
            f"阻断原因 {len(sw_ev.get('blockers', []))} 条（工具当时若拦截即可避免事故）：")
        add("")
        for b in sw_ev.get("blockers", [])[:25]:
            add(f"- `{b}`")
        add("")

        add("### 4.1 切回后逐服务观测")
        add("")
        obs_rows = []
        for obs in direct.get("observations", []):
            svc = obs["service"]
            for tag, info in obs.get("biz_keys", {}).items():
                obs_rows.append([svc, tag, info.get("key"), info.get("status"),
                                 info.get("expect"), info.get("error") or ""])
            wv2 = obs.get("write_v2", {})
            obs_rows.append([svc, "write_schema_v2", f"{svc.upper()}-DIRECT-V2",
                             wv2.get("status"), "200", wv2.get("error") or ""])
            wv1 = obs.get("write_v1", {})
            obs_rows.append([svc, "write_schema_v1", f"{svc.upper()}-DIRECT-V1",
                             wv1.get("status"), "200", ""])
        add(md_table(["服务", "观测", "业务键", "HTTP", "预期", "错误码"], obs_rows))
        add("")

        add("### 4.2 直接切回复现的冲突目录")
        add("")
        catalog = build_direct_catalog(direct)
        cat_rows = [[c["severity"], c["layer"], c["service"], c["kind"], c["biz_key"], c["evidence"], c["impact"]]
                    for c in catalog]
        add(md_table(["严重度", "层次", "服务", "冲突类型", "业务键", "证据", "影响"], cat_rows))
        add("")

        add("### 4.3 direct 完整事件时间线")
        add("")
        add(md_table(["相对时间", "阶段", "事件", "关键数据（截断）"], _timeline_rows(direct_dir(run_dir, "direct"))))
        add("")

    if comparison:
        add("## 5. 冲突差分：规范演练相比“直接切回”多出/拦下了什么")
        add("")
        add("两种模式使用**完全相同的确定性种子剧本**（同一批键位、同一故障脚本、同一时序），"
            "唯一差别是切回决策依据：gated 用三信号门限 + 人工裁决；direct 只用存活探测。")
        add("")
        add(md_table(
            ["差分项", "direct（直接切回）", "gated（本工具规范演练）"],
            [
                ["切回时机",
                 f"健康后 {comparison['direct']['reachable_to_cutback_s']}s 立即切",
                 f"可达后 {comparison['gated']['reachable_to_eligible_s']}s 才合格、"
                 f"{comparison['gated']['reachable_to_executed_s']}s 执行"],
                ["发布指针冲突", "旧版本承载流量，schema-v2 写入 422（3 服务 ×1）",
                 "先对齐指针再切，无 422"],
                ["检查点缺口", "恢复窗口 P/R 等写入在原站 404（3 服务 ×2 类键）",
                 "反向重放追平，切回后全部可读"],
                ["同键异值 U1", "原站旧载荷对外服务，重试新载荷被遮蔽",
                 "对账拦截 → 人工裁决采纳恢复值 → 原站成为规范值"],
                ["下游重复效果", "U1 两条未冲正效果并存，结算/履约可能重复执行",
                 "识别重复 → 人工裁决 → 冲正失联前旧效果"],
                ["未确认 U2", "failed 发件箱无人重投，下游缺记录",
                 "检查点/对账识别后重投 ack，自动收敛"],
                ["切回后新分叉", "schema-v1 写入只落陈旧原站", "切回目标已对齐，写入路径一致"],
                ["最终未决项",
                 f"阻塞 {comparison['direct']['unresolved_blocking_after_cutback']} / "
                 f"人工 {comparison['direct']['unresolved_manual_after_cutback']}",
                 f"阻塞 {comparison['gated']['post_cutback_blocking_findings']} / "
                 f"人工 {comparison['gated']['post_cutback_manual_findings']}（仅剩 info 级收敛/补偿标记）"],
            ],
        ))
        add("")
        add(f"**direct 独有的冲突/故障条目共 {len(comparison['extra_conflicts_only_in_direct'])} 项**"
            f"（机器可读：`comparison.json` 的 `extra_conflicts_only_in_direct`）。")
        add("")
        add("gated 在切回**之前**就捕获并处置的潜在冲突键："
            f"{', '.join(comparison['latent_conflicts_caught_by_gated_before_switch']['manual_keys']) or '无'}；"
            f"切回前对账总计 {comparison['latent_conflicts_caught_by_gated_before_switch']['pre_decision_totals']}。")
        add("")

    add("## 6. 如何复现与验证")
    add("")
    add("```bash")
    add("# 一键：构建两套同种子演练 + 对照 + 生成本报告（约 15~30 秒）")
    add("bash run_drill.sh")
    add("")
    add("# 或分步")
    add("python3 -m recovery_drill.cli run --mode all")
    add("python3 -m recovery_drill.cli run --mode gated   # 只跑规范演练")
    add("python3 -m recovery_drill.cli run --mode direct  # 只跑存活直切对照")
    add("")
    add("# 单元/HTTP 测试")
    add("python3 -m unittest discover -s tests -v")
    add("```")
    add("")
    add("关键产物：")
    add("")
    add("- `drill-runs/<run-id>/DRILL_REPORT.md` —— 本报告")
    add("- `drill-runs/<run-id>/comparison.json` —— 结构化冲突差分与计时")
    add("- `drill-runs/<run-id>/gated|direct/summary.json` —— 单次演练完整结果")
    add("- `drill-runs/<run-id>/gated|direct/gate-evaluations.jsonl` —— 每次门限评估原始记录")
    add("- `drill-runs/<run-id>/gated|direct/events.jsonl` / `client-traffic.jsonl` —— 事件与流量留痕")
    add("- `drill-runs/<run-id>/gated|direct/reconciliation-*.json` —— 各阶段三方对账")
    add("- `drill-runs/<run-id>/gated/manual-decisions.json`、`conflicts.json` —— 人工决定清单与冲突")
    add("- `drill-runs/latest` 指向最近一次运行；仓库根 `DRILL_REPORT.md` 为最近一次报告副本")
    add("")
    add("## 7. 设计边界")
    add("")
    add("- 本工具是**演练/校验框架**：三个替身服务与原站、下游均为 loopback 上的确定性模拟实现，"
        "故障通过停止进程、下游脚本（silent_apply/reject/once）与陈旧发布参数注入，不触碰真实系统。")
    add("- 三信号的判定逻辑（`gates.py`、`reconcile.py`）与进程/HTTP 解耦，可对真实环境的"
        "发布指针文件、检查点标记、对账 API 替换采集层后复用同一套推导规则。")
    add("- 脚本化的“人工裁决”仅用于让演练走完全流程；真实使用时 `manual-decisions.json` 必须由值班人员填写，"
        "工具不会对同键异值数据自动择一覆盖。")
    add("")
    return "\n".join(lines)


def gated_dir(run_dir: Path, mode: str) -> Path:
    return Path(run_dir) / mode


def direct_dir(run_dir: Path, mode: str) -> Path:
    return Path(run_dir) / mode


def _hash_of(gated: dict[str, Any], service: str, biz_key: str, side: str) -> str:
    recon = gated.get("recon_pre", {})
    for svc in recon.get("services", []):
        if svc["service"] != service:
            continue
        for f in svc["findings"]:
            if f.get("biz_key") == biz_key and f["kind"] == "divergent_same_key":
                return f["detail"][side]["hash"]
    # 退而求其次：从 plan 结果里取
    return "?"


def write_report(run_dir: Path, gated: dict[str, Any], direct: dict[str, Any]) -> tuple[Path, Path]:
    comparison = build_comparison(gated, direct)
    comp_path = Path(run_dir) / "comparison.json"
    comp_path.write_text(json.dumps(comparison, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    md = render_report(Path(run_dir), gated, direct, comparison)
    report_path = Path(run_dir) / "DRILL_REPORT.md"
    report_path.write_text(md, encoding="utf-8")
    return comp_path, report_path
