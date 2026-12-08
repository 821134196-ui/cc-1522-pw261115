# 三个本机替身服务 · 恢复演练工具（recovery_drill）

一套**可在本机真实运行**的灾备恢复/切回演练工具。它自带一套 loopback 拓扑：

- **三个替身恢复服务**（恢复站）：`order` / `payment` / `inventory`，端口 `18101–18103`（gated 模式）；
- 对应的**三个原站服务**：同构实现，端口 `18091–18093`；
- 一个**下游接收服务**（`18081`，模拟结算/履约下游，支持幂等去重与故障脚本）；
- 一个**流量入口 director**（`18080`，按 `traffic-pointer.json` 把 `/<service>/...` 代理到当前站点）。

演练回答三个问题：

1. 恢复站接管流量后，**什么时候才允许把流量切回原站**？—— 切回条件必须从
   **发布指针、数据库检查点、业务对账**三类证据推导，`/health` 存活探测 200 **不算完成**；
2. 事故窗口里有两类写入：一类**已推下游并确认**（C/P 类），另一类在原站失联前**没有确认**
   （U1 应答丢失但下游可能已落库、U2 推送被拒绝）——其中同键异值与下游重复副作用**必须人工决定**；
3. 先做规范演练（gated：接管 → 原站提前可达 → 三信号门控 → 人工裁决 → 安全切回），
   再用**完全相同的种子剧本**跑一次“只看存活探测就直接切回”的对照（direct），
   用结构化冲突差分复现**直接切回会多出的冲突与故障**。

> 全部代码仅使用 Python 3.11 标准库（`http.server` + `sqlite3` + `urllib`），无第三方依赖。

---

## 快速开始

```bash
# 一键：跑 gated + direct 两套同种子演练，生成对照与报告（约 15~30 秒）
bash run_drill.sh

# 等价命令
python3 -m recovery_drill.cli run --mode all

# 只跑规范演练 / 只跑直接切回对照
python3 -m recovery_drill.cli run --mode gated
python3 -m recovery_drill.cli run --mode direct

# 单元测试 + 真实 HTTP 冒烟测试（11 个用例）
python3 -m unittest discover -s tests -v
```

运行结束后：

- 终端打印本次运行目录与一句话结论；
- 完整中文报告：`drill-runs/<run-id>/DRILL_REPORT.md`，并复制一份到仓库根 `DRILL_REPORT.md`；
- 结构化差分：`drill-runs/<run-id>/comparison.json`；
- `drill-runs/latest` 是指向最近一次运行的符号链接（不支持 symlink 的文件系统退化为指针文件）。

每次运行使用新的时间戳目录与独立端口段（gated 基址 `18080`、direct 基址 `18280`），
结束后编排器会终止全部 8 个子进程，可反复运行。

---

## 任务要求 → 实现对照

| 任务要求 | 实现位置 | 运行证据 |
| --- | --- | --- |
| 针对本机三个替身服务 | `recovery_drill/services/business.py`（`--role recovery --service order/payment/inventory`），由 `topology.py` 拉起 3 个替身进程 | 报告 §1 端口表；`logs/recovery-*.log`；`summary.json` 的 `ports` |
| 恢复站先接管流量 | `scenario.run_shared_incident`：停止原站三进程模拟失联 → `director` `/admin/switch` 把 `traffic-pointer.json` 切到 `recovery` → 经入口探针验证 | 事件 `origin_lost`、`traffic_taken_over`；`events.jsonl` |
| 一类写入已推到下游 | C 类 `ORD/PAY/INV-C1/C2`（事故前）与 P 类 `*-P1/P2`（接管后），下游 durable + ack，发件箱 `state=acked` | `client-traffic.jsonl` 中 `push.state=acked`；下游 `effects` 表 |
| 另一类原站失联前没有确认 | U1 下游 `silent_apply`（先落库、延迟应答，业务侧超时记 `unknown`）；U2 `reject`（`failed`，下游无记录）；故障脚本 `control/downstream-script.json` | 事件 `u_class_unconfirmed`；对账 `origin_only_in_doubt` / `origin_only_unconfirmed_push` |
| 从发布指针推导切回条件 | `gates.gate_release`：原站加载版本必须等于 `control/release-pointer.json` 的 `release_id`，且 `schema_version`/`epoch` 不落后 | `gate-evaluations.jsonl` 中 G1=FAIL（陈旧 `26.10/1490`）→ 对齐后 PASS |
| 从数据库检查点推导 | `store.ServiceStore.publish_checkpoint`（SQLite `wal_checkpoint(TRUNCATE)` + `checkpoints/<role>/<svc>.json` 标记，含 seq/write_id）；`gates.gate_checkpoint` 比较双方 `write_id` 集合与标记一致性 | 阻断原因 `missing_recovery_write_ids`、`checkpoint_marker_invalid`；反向重放后 G2 PASS |
| 从业务对账推导 | `reconcile.classify` 三方比对（原站 records / 恢复站 records / 下游 effects + 发件箱），输出 10 类 finding | `reconciliation-pre-decision.json`、`reconciliation-final.json` |
| 不能把存活探测当完成 | `gates.evaluate_cutback` 中 `liveness` 仅附带记录，`liveness_used_as_gate=false`，`cutback_allowed = G1∧G2∧G3`；单测 `test_liveness_never_alone_allows` | 报告 §3.2：首次评估 8 个健康探针全绿但判定 BLOCK（33 条原因） |
| 先恢复流量再模拟原站提前可达 | 剧本顺序严格为：接管 → 恢复窗口写入 → 以陈旧发布重启原站并等待 `/health` 200 | 锚点 `traffic_taken_over=4.4s` → `origin_reachable=5.0s` |
| 记录何时可切回 | 锚点时间线 + `cutback_eligible`（三信号全绿时刻）与 `cutback_executed`（实际切换），并计算“可达→可切回”间隔 | 报告 §3.1；`summary.json.anchors`；`comparison.json.gated` |
| 记录哪些数据须人工决定 | 按 `manual_key=<service>:<biz_key>` 去重产出 `manual-decisions.json`（冲突双方载荷指纹、下游证据、裁决、执行动作、时间）；工具绝不静默覆盖同键异值 | 报告 §3.3；`gated/manual-decisions.json`、`conflicts.json` |
| 比直接切回复现多出的冲突 | `run_direct` 仅以 health 触发立即切回并做业务观测 + 事后对账；`report.build_direct_catalog` 生成 33 项冲突目录与差分 | `comparison.json.extra_conflicts_only_in_direct`；报告 §4–§5 |

---

## 拓扑与数据流

```
                         control/  (文件即事实来源)
        release-pointer.json ──► G1 发布指针门限
        traffic-pointer.json  ──► director 代理路由
        downstream-script.json ──► 下游故障注入
        manual-decisions.json ──► 人工裁决记录
                                   │
  业务客户端/演练器 ──► director :18080 ──┬─ /order/*     ──► 原站 :18091 / 替身 :18101
                                          ├─ /payment/*  ──► 原站 :18092 / 替身 :18102
                                          └─ /inventory/*──► 原站 :18093 / 替身 :18103
                                   每个业务服务 ──outbox──► downstream :18081 (/ingest)
                                   每个业务服务 ──SQLite──► state/<role>/<svc>.db
                                   检查点标记 ────────────► checkpoints/<role>/<svc>.json
```

- director 每次请求读取 `traffic-pointer.json`（也可通过 `POST /admin/switch` 原子改写），
  按服务选择 `origin` 或 `recovery` 上游，透明转发方法/JSON 体/状态码，并回带 `X-Drill-Side`。
- 业务服务的写入在一个 SQLite 事务内落 `write_log` + `records` + `outbox`，
  随后同步推送下游；推送结果如实记为 `acked / unknown / failed`。
- 跨站复制以 `write_id`（全局唯一）幂等；重放遇到**同键不同值**时不覆盖本地记录，
  而是登记 `conflicts` 表并返回 `status=conflict`，交给对账与人工裁决。

### 端口表（`--mode all` 实际使用）

| 角色 | gated 段 | direct 段 |
| --- | --- | --- |
| director 流量入口 | 18080 | 18280 |
| downstream 下游 | 18081 | 18281 |
| 原站 order/payment/inventory | 18091–18093 | 18291–18293 |
| 替身恢复站 order/payment/inventory | 18101–18103 | 18301–18303 |

---

## 切回条件的推导规则

`recovery_drill/gates.py` 是纯判定层（不依赖进程），采集层在 `gates.collect_gate_evidence` /
`reconcile.collect_service_evidence`（HTTP 管理端点）。

- **G1 发布指针** `gate_release`：对三个业务域逐一要求
  `origin.reported_release == release-pointer.release_id`，
  且 `origin.schema_version >= pointer.schema_version`、
  `origin.pointer_epoch >= pointer.epoch`。
  演练中原站提前可达时以旧镜像 `26.10/1490`（schema 1、epoch 6）重启 → 三条原因/服务。
  修复动作是把指针版本 `load-release` 到原站（模拟发布推进/滚动）。

- **G2 数据库检查点** `gate_checkpoint`：
  1. 原站 `write_log` 的 `write_id` 集合必须覆盖恢复站全部已提交写入（反向追平）；
  2. 原站检查点标记 `checkpoints/origin/<svc>.json` 存在、`seq == 库内 head_seq`，
     且 `PRAGMA wal_checkpoint(TRUNCATE)` 成功。
  事故剧本故意让原站头部停在 U 写（head=6）而已发布检查点停在 C（seq=4），
  恢复站则持有 P/U1重试/R1（4 个新 write_id）——缺口被精确量化。

- **G3 业务对账** `gate_reconciliation`：`reconcile.classify` 的 finding 中
  无未处理 `blocking`；所有 `requires_manual` 项必须存在 `applied=true` 的裁决记录。
  分类包括：`converged`、`divergent_same_key`（同键异值，人工）、
  `recovery_only`（待反向复制）、`origin_only_unconfirmed_push`（可重投收敛）、
  `origin_only_in_doubt`（对照下游是否已落库）、`downstream_duplicate_effect`（重复副作用，人工冲正）、
  `open_conflict_record`、`downstream_effect_compensated` 等。

- **合取**：`cutback_allowed = G1.ok AND G2.ok AND G3.ok`。
  存活快照（8 个 `/health`）写入评估记录但 `liveness_used_as_gate=false`。

gated 流程中的评估序列（本次运行实测）：

| 触发点 | G1 | G2 | G3 | 判定 |
| --- | --- | --- | --- | --- |
| 原站刚 health 200（early_return_health_ok） | FAIL | FAIL | FAIL | BLOCK（33 条） |
| 轮询（poll_while_stale） | FAIL | FAIL | FAIL | BLOCK |
| 发布对齐后 | PASS | FAIL | FAIL | BLOCK（24 条） |
| 检查点反向追平后 | PASS | PASS | FAIL | BLOCK（12 条：U2 + 3×U1 人工项） |
| 人工裁决并执行后 | PASS | PASS | PASS | **ALLOW（0 条）** |
| 切回后验证 + 再检查点 | PASS | PASS | PASS | ALLOW |

---

## 两类写入与“须人工决定”的数据

每个业务域（共 3 个）各有一个人工键 `{service}:{PREFIX}-U1`：

- 原站失联前提交 `ORD-U1`（amount=100，write_id `W-ORDER-U1-ORIG`，幂等键 `idem-order-u1`），
  推下游时下游按脚本 `silent_apply`：**效果已 durable 落库但应答延迟到客户端超时之后**，
  业务侧只能记 `unknown`；该写晚于最后一个检查点，恢复站没有它。
- 切换到恢复站后，客户端对同一业务键重试，但携带**新报价 amount=120** 且使用**新幂等键**
  `idem-order-u1-retry`，恢复站作为新键提交并成功推下游（write_id `W-ORDER-RETRY-U1`）。
- 三方对账因此发现：
  1. `divergent_same_key`：同键两载荷（hash 不同），自动化不得覆盖；
  2. `downstream_duplicate_effect`：下游同一 `ORD-U1` 有两条未冲正效果
     （旧的静默投递 + 新的确认投递），直接切回会让结算/履约重复执行；
  3. `open_conflict_record`：反向重放时原站冲突表登记的未决冲突。
- 另有 `ORD-U2`（amount=200）推送被脚本 `reject`，下游无记录——属**可自动收敛**项：
  检查点追平后调用 `/admin/flush-outbox` 重投（故障规则 `once=true` 已触发）即 `acked`。

gated 演练用脚本化操作员产出裁决（`decided_by="drill-operator(scripted adjudication fixture)"`，
并模拟 `MANUAL_REVIEW_DELAY_S` 审阅耗时）：对 3 个 U1 键均裁决 `keep_recovery`
→ 原站 `/admin/resolve choose=remote` 采纳恢复值 → 下游 `/admin/compensate` 冲正旧效果
→ 重投 U2。真实使用时该裁决文件必须由值班人员填写，工具只负责列出清单、校验裁决已执行。

---

## 直接切回对照与冲突差分

`direct` 模式复用 `run_shared_incident` 的**逐字相同剧本**（相同键位、ID、脚本、时序），
唯一区别：原站一返回 `/health=200`，编排器立即 `POST /admin/switch side=origin`
（实测健康后约 `0.12s`），随后做切回后观测与事后对账，**不做任何修复**。

本次运行差分结果（`comparison.json`）：

- direct 在切换时刻三信号判定为 BLOCK（33 条阻断原因，与 gated 首次评估一致），
  但存活探针触发了切换；
- 切回后业务观测：`BASE/C1/U1` 可读但 U1 返回**旧载荷**（hash 与原站旧值一致）；
  `P1/R1` 经入口读取 **HTTP 404**（恢复窗口已确认写入在原站不可见）；
  schema-v2 新写入被旧版本 **HTTP 422 `release_schema_incompatible`**；
  schema-v1 写入虽成功却只落在陈旧原站，制造新分叉；
- 事后对账：阻塞 12（9 个 `recovery_only` + 3 个 U2 未确认）、人工 6
  （3 个异值 + 3 个下游重复）；
- `build_direct_catalog` 去重后得到 **33 项 `extra_conflicts_only_in_direct`**
  （8 类：用户可见的丢失/拒绝/陈旧服务/新分叉，与对账层的异值、重复、未确认、恢复独有）；
- gated 切回后：0 个 HTTP 错误、最终对账阻塞/人工均为 0，三个服务的切回后读校验与新写入
  （`*-AFTER-CB-1`）全部通过。

报告 §5 用对照表逐项列出“direct 多出的冲突”与“gated 在切回前如何拦下/消解”。

---

## 目录结构

```
workspace/
├── run_drill.sh                  # 一键入口
├── DRILL_REPORT.md               # 最近一次运行报告副本（生成）
├── recovery_drill/
│   ├── config.py                 # 服务清单、版本常量、端口段、时序
│   ├── util.py                   # 墙钟/单调时钟 Recorder（JSONL 事件）
│   ├── httpkit.py                # 标准库 HTTP 客户端 + 健康等待
│   ├── store.py                  # SQLite：write_log/records/outbox/conflicts/检查点；下游存储+脚本
│   ├── reconcile.py              # 三方对账采集与纯分类
│   ├── gates.py                  # G1/G2/G3 切回条件推导（纯判定）
│   ├── topology.py               # 8 进程拉起/停止、指针文件、流量切换
│   ├── scenario.py               # 确定性剧本 + run_gated/run_direct 两条流程
│   ├── drill.py                  # 单模式执行与 summary 落盘、进程清理
│   ├── report.py                 # comparison.json + DRILL_REPORT.md 生成
│   ├── cli.py                    # python -m recovery_drill.cli
│   └── services/
│       ├── business.py            # 通用业务服务（原站/替身共用，含推送/重放/裁决/检查点端点）
│       ├── downstream.py         # 下游接收（幂等 + silent_apply/reject 脚本）
│       └── director.py           # 流量指针反向代理
├── tests/
│   ├── test_core.py              # 存储/重放冲突/三信号门限/对账分类（10 用例）
│   └── test_http_smoke.py        # 真实 HTTP：推送 ack/unknown、故障 once、director 路由（1 用例含多断言）
└── drill-runs/<run-id>/
    ├── DRILL_REPORT.md
    ├── comparison.json
    ├── latest -> <run-id>
    └── gated|direct/
        ├── control/              # release-pointer / traffic-pointer / downstream-script / manual-decisions
        ├── state/                # origin|recovery/<svc>.db + downstream.db
        ├── checkpoints/          # origin|recovery/<svc>.json 检查点标记
        ├── logs/                 # 8 个进程的 stdout/stderr 日志
        ├── events.jsonl          # 全部事件（含相对秒）
        ├── gate-evaluations.jsonl# 每次门限评估原始判定
        ├── client-traffic.jsonl  # 经入口/管理面的每个 HTTP 动作留痕
        ├── reconciliation-*.json # 各阶段三方对账
        ├── conflicts.json        # 冲突明细 + 裁决
        ├── manual-decisions.json # 人工决定清单与执行结果
        └── summary.json          # 该模式完整结果
```

## 扩展到真实环境

判定层与采集层已解耦：把 `gates.collect_gate_evidence` / `reconcile.collect_service_evidence`
替换为对真实发布指针（如发布系统的 pointer/current 符号链接或 API）、真实数据库检查点
（如 `SHOW MASTER STATUS` / WAL LSN / checkpoint 表）、真实对账任务结果的采集，
即可复用同一套合取规则与报告/差分框架；`scenario.py` 的剧本则可作为演练 runbook 的模板。

## 边界说明

- 本工具是**演练与校验框架**：所有服务、数据、故障均在本机 loopback 上模拟，
  故障注入方式为停止进程、下游脚本、陈旧发布参数，不接触任何真实系统。
- 脚本化人工裁决仅用于让演练走通；工具不会对 `divergent_same_key` 数据自动择一覆盖。
- 运行产物中的 `*.db`、`*.log` 已被 `.gitignore` 忽略；`drill-runs/` 整体亦被忽略，
  需要留存报告时请复制 `DRILL_REPORT.md` 与 `comparison.json`。
