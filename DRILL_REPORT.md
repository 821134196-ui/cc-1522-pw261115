# 本机三个替身服务 · 恢复演练报告

- 生成时间（UTC）：2026-12-08T00:52:16.280+00:00
- 运行目录：`/workspace/drill-runs/20261208-085157`
- 工具：`recovery_drill`（Python 3 标准库实现，无外部依赖）
- 演练对象：本机 3 个替身恢复服务（order/payment/inventory） + 对应 3 个原站服务 + 1 个下游接收服务 + 1 个流量入口，共 8 个 loopback 进程
- 核心原则：**切回条件由发布指针、数据库检查点、业务对账三者合取推导；存活探测只记录、不算完成**

## 0. 结论摘要

> 直接切回在原站健康后 0.14s 即执行，复现 33 项额外冲突/故障（含 9 个 HTTP 4xx）；规范演练等到可达后 3.12s 三信号全绿且 3 个键完成人工裁决才切回，切回后 0 个 HTTP 错误、0 个未决阻塞。

| 指标 | 规范门控演练 gated | 存活探测直切 direct |
| --- | --- | --- |
| 切回触发 | release_pointer + db_checkpoint + business_reconciliation 三信号合取，人工项裁决执行 | 仅以 origin /health=200 存活探测作为切回完成条件 |
| 原站可达 → 切回耗时 | 3.133s（其中到达切回合格点 3.122s） | 0.138s（健康即切） |
| 切回时三信号判定 | ALLOW（G1/G2/G3 全 PASS） | **BLOCK**（allowed=False，33 条阻断原因） |
| 须人工决定的业务键 | 3 个：order:ORD-U1, payment:PAY-U1, inventory:INV-U1 | 未走裁决流程，冲突原样保留 |
| 切回后 HTTP 4xx/5xx | 0 | 9 |
| 切回后未决阻塞/人工项 | 0 / 0 | 12 / 6 |
| 复现的额外冲突目录 | 0（切回前已消解） | 33 项 |
| 端到端验证 | 全部通过 | 观测到丢失/拒绝/陈旧数据 |


## 1. 拓扑与端口

| 模式 | 角色 | 监听地址 |
| --- | --- | --- |
| gated | director 流量入口 | 127.0.0.1:18080 |
| gated | downstream 下游接收 | 127.0.0.1:18081 |
| gated | 原站 order（订单替身服务） | 127.0.0.1:18091 |
| gated | 替身恢复站 order（订单替身服务） | 127.0.0.1:18101 |
| gated | 原站 payment（支付替身服务） | 127.0.0.1:18092 |
| gated | 替身恢复站 payment（支付替身服务） | 127.0.0.1:18102 |
| gated | 原站 inventory（库存替身服务） | 127.0.0.1:18093 |
| gated | 替身恢复站 inventory（库存替身服务） | 127.0.0.1:18103 |
| direct | director 流量入口 | 127.0.0.1:18280 |
| direct | downstream 下游接收 | 127.0.0.1:18281 |
| direct | 原站 order（订单替身服务） | 127.0.0.1:18291 |
| direct | 替身恢复站 order（订单替身服务） | 127.0.0.1:18301 |
| direct | 原站 payment（支付替身服务） | 127.0.0.1:18292 |
| direct | 替身恢复站 payment（支付替身服务） | 127.0.0.1:18302 |
| direct | 原站 inventory（库存替身服务） | 127.0.0.1:18293 |
| direct | 替身恢复站 inventory（库存替身服务） | 127.0.0.1:18303 |


每个模式的运行工件位于 `<run-dir>/<mode>/`：`control/`（发布指针、流量指针、下游脚本、人工裁决）、`state/`（各服务 SQLite 库）、`checkpoints/`（检查点标记）、`logs/`（进程日志）、`events.jsonl`、`gate-evaluations.jsonl`、`client-traffic.jsonl`、`reconciliation-*.json`、`summary.json`。

## 2. 场景剧本：两类写入与冲突种子

三个业务域使用同构但独立的确定性键位（以 order 为例，payment/inventory 替换前缀 PAY/INV）：

| 写入群体 | 键位示例 | 发生时点 | 推送/确认状态 | 在切回推导中的作用 |
| --- | --- | --- | --- | --- |
| 基线 BASE | ORD-BASE-1/2 | 事故前，经入口→原站 | 已推送 ack；检查点复制到替身 | 两站一致，对账 converged |
| C 类：已推下游 | ORD-C1/C2 | 事故前原站 | 下游 ack 且 durable；随后发布检查点并复制到恢复站 | 证明已确认写入在检查点前缀内，接管不丢 |
| U1：失联前未确认（ACK 丢失） | ORD-U1（原始载荷 amount=100） | 原站失联前 | 下游**已静默落库**但应答超时 → 业务记 unknown；检查点未发布，恢复站没有该写 | 对账发现下游匹配效果 → 重复副作用 + 同键异值碰撞的一半 |
| U2：失联前未确认（确定失败） | ORD-U2（amount=200） | 原站失联前 | 下游脚本拒绝 → failed，下游无记录 | 检查点差距证据；修复阶段重投自动收敛 |
| P 类：恢复窗口已推下游 | ORD-P1/P2 | 接管后→替身 | 下游 ack | 恢复站独有，切回前必须反向追平原站 |
| U1 重试碰撞 | ORD-U1（重试载荷 amount=120，新幂等键） | 接管后→替身 | 下游 ack（第二条效果） | 与原站 U1 同键异值；下游两条未冲正效果 → **必须人工裁决** |
| R1：恢复独有 | ORD-R1 | 接管后→替身 | 下游 ack | 反向重放后在原站可见 |
| 切回后验证 | ORD-AFTER-CB-1 | gated 切回后→原站 | 下游 ack | 验证切回后写入路径正确 |


## 3. 规范演练（gated）：先恢复流量，再等原站提前可达，按三信号推导切回

### 3.1 关键时间锚点（相对演练起点）

| 锚点 | 含义 | 相对时间 |
| --- | --- | --- |
| topology_ready | 拓扑就绪（8 进程健康） | 1.093s |
| baseline_synced | 基线经检查点复制一致 | 1.915s |
| c_class_checkpointed | C 类已确认写入进入检查点前缀并复制 | 2.466s |
| u_class_unconfirmed | U 类两类未确认写入完成（unknown/failed） | 4.808s |
| origin_lost | 原站三进程停止（失联） | 5.382s |
| traffic_taken_over | 流量指针切到恢复站（恢复流量） | 5.392s |
| recovery_window_done | 恢复窗口 P/U1重试/R1 写入完成 | 5.829s |
| origin_reachable | **原站提前可达**（陈旧版本 26.10/1490，health 200） | 6.115s |
| release_aligned | G1 修复：原站发布对齐指针 26.11/1522 | 6.977s |
| checkpoint_caught_up | G2 修复：恢复日志反向追平 + 检查点标记 | 7.732s |
| manual_decisions_required | 对账产出人工决定清单 | 7.85s |
| manual_decisions_recorded | 人工裁决记录（脚本化操作员） | 8.751s |
| remediation_applied | 裁决执行：采纳恢复值/冲正下游/重投 U2 | 9.12s |
| cutback_eligible | **三信号全绿：首次可切回时刻** | 9.237s |
| cutback_executed | 流量指针切回原站（执行切回） | 9.248s |
| post_cutback_verified | 切回后读/写验证通过 | 10.016s |
| drill_complete | 演练完成 | 10.125s |


**“原站可达”到“允许切回”相隔 3.122 秒**——这正是存活探测无法给出的等待区间；切回实际执行于 9.248s。

### 3.2 门限评估快照（每次评估均写入 `gate-evaluations.jsonl`）

| 相对时间 | 触发点 | 存活全绿 | G1 发布指针 | G2 检查点 | G3 业务对账 | 切回判定 | 阻断原因数 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 6.325s | early_return_health_ok | ✅ | FAIL | FAIL | FAIL | BLOCK | 33 |
| 6.867s | poll_while_stale | ✅ | FAIL | FAIL | FAIL | BLOCK | 33 |
| 7.077s | after_release_align | ✅ | PASS | FAIL | FAIL | BLOCK | 24 |
| 7.846s | after_checkpoint_catchup | ✅ | PASS | PASS | FAIL | BLOCK | 12 |
| 9.235s | all_gates_green_after_manual | ✅ | PASS | PASS | PASS | **ALLOW** | 0 |
| 10.123s | post_cutback_reconciliation | ✅ | PASS | PASS | PASS | **ALLOW** | 0 |


第一次评估（原站刚 health 200）的阻断原因：

- `order: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'`
- `order: schema_too_old: origin_schema=1 < pointer_schema=2`
- `order: pointer_epoch_stale: origin_epoch=6 < pointer_epoch=7`
- `payment: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'`
- `payment: schema_too_old: origin_schema=1 < pointer_schema=2`
- `payment: pointer_epoch_stale: origin_epoch=6 < pointer_epoch=7`
- `inventory: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'`
- `inventory: schema_too_old: origin_schema=1 < pointer_schema=2`
- `inventory: pointer_epoch_stale: origin_epoch=6 < pointer_epoch=7`
- `order: missing_recovery_write_ids=4: ['W-ORDER-P1', 'W-ORDER-P2', 'W-ORDER-R1', 'W-ORDER-RETRY-U1']`
- `order: checkpoint_marker_invalid: marker_seq=4 head_seq=6 wal=busy=0 log=0 checkpointed=0`
- `payment: missing_recovery_write_ids=4: ['W-PAYMENT-P1', 'W-PAYMENT-P2', 'W-PAYMENT-R1', 'W-PAYMENT-RETRY-U1']`
- `payment: checkpoint_marker_invalid: marker_seq=4 head_seq=6 wal=busy=0 log=0 checkpointed=0`
- `inventory: missing_recovery_write_ids=4: ['W-INVENTORY-P1', 'W-INVENTORY-P2', 'W-INVENTORY-R1', 'W-INVENTORY-RETRY-U1']`
- `inventory: checkpoint_marker_invalid: marker_seq=4 head_seq=6 wal=busy=0 log=0 checkpointed=0`
- `order: recovery_only@ORD-P1`
- `order: recovery_only@ORD-P2`
- `order: recovery_only@ORD-R1`
- `order: origin_only_unconfirmed_push@ORD-U2`
- `order: manual_decision_pending:order:ORD-U1(divergent_same_key)`
- `order: manual_decision_pending:order:ORD-U1(downstream_duplicate_effect)`
- `payment: recovery_only@PAY-P1`
- `payment: recovery_only@PAY-P2`
- `payment: recovery_only@PAY-R1`
- `payment: origin_only_unconfirmed_push@PAY-U2`
- `payment: manual_decision_pending:payment:PAY-U1(divergent_same_key)`
- `payment: manual_decision_pending:payment:PAY-U1(downstream_duplicate_effect)`
- `inventory: recovery_only@INV-P1`
- `inventory: recovery_only@INV-P2`
- `inventory: recovery_only@INV-R1`
- `inventory: origin_only_unconfirmed_push@INV-U2`
- `inventory: manual_decision_pending:inventory:INV-U1(divergent_same_key)`
- `inventory: manual_decision_pending:inventory:INV-U1(downstream_duplicate_effect)`

> 说明：评估记录中 `liveness_used_as_gate=false`；存活快照只用于证明“进程可达”，`cutback_allowed` 仅由 G1∧G2∧G3 决定。

### 3.3 哪些数据必须人工决定

| 人工键 | 冲突表现 | 双方载荷指纹 | 裁决 | 裁决者 | 状态 | 裁决时间(UTC) |
| --- | --- | --- | --- | --- | --- | --- |
| order:ORD-U1 | divergent_same_key, downstream_duplicate_effect, open_conflict_record | 原站旧值 hash db566e000cfc9e06 / 恢复值 hash 517929cc7b1dcaa1 | keep_recovery | drill-operator(scripted adjudication fixture) | 已执行 | 2026-12-08T00:52:04.922+00:00 |
| payment:PAY-U1 | divergent_same_key, downstream_duplicate_effect, open_conflict_record | 原站旧值 hash 161c989031b7a0ef / 恢复值 hash c2fd00bb6251775b | keep_recovery | drill-operator(scripted adjudication fixture) | 已执行 | 2026-12-08T00:52:04.922+00:00 |
| inventory:INV-U1 | divergent_same_key, downstream_duplicate_effect, open_conflict_record | 原站旧值 hash e315ad0fc0ea08b1 / 恢复值 hash 12e56643635b4aff | keep_recovery | drill-operator(scripted adjudication fixture) | 已执行 | 2026-12-08T00:52:04.922+00:00 |


裁决与执行动作（详见 `gated/manual-decisions.json` 与 `conflicts.json`）：

- **order:ORD-U1**：故障期重试载荷（新报价 120）为客户端最新意图且已确认推送；原站 U1 为失联前未确认写入，其下游效果经对账确认为 ACK 丢失的重复投递，应予冲正
  - origin order /admin/resolve choose=remote（同键异值以恢复站为准）
  - downstream compensate idem-order-u1（冲正失联前静默落库的旧效果）
  - origin order flush outbox U2（下游无效果，重投自动收敛）
  - U2 重投结果：[('idem-order-u2', 'acked')]
- **payment:PAY-U1**：故障期重试载荷（新报价 120）为客户端最新意图且已确认推送；原站 U1 为失联前未确认写入，其下游效果经对账确认为 ACK 丢失的重复投递，应予冲正
  - origin payment /admin/resolve choose=remote（同键异值以恢复站为准）
  - downstream compensate idem-payment-u1（冲正失联前静默落库的旧效果）
  - origin payment flush outbox U2（下游无效果，重投自动收敛）
  - U2 重投结果：[('idem-payment-u2', 'acked')]
- **inventory:INV-U1**：故障期重试载荷（新报价 120）为客户端最新意图且已确认推送；原站 U1 为失联前未确认写入，其下游效果经对账确认为 ACK 丢失的重复投递，应予冲正
  - origin inventory /admin/resolve choose=remote（同键异值以恢复站为准）
  - downstream compensate idem-inventory-u1（冲正失联前静默落库的旧效果）
  - origin inventory flush outbox U2（下游无效果，重投自动收敛）
  - U2 重投结果：[('idem-inventory-u2', 'acked')]

### 3.4 切回后验证

| 服务 | U1 读取 | U1=裁决规范值 | P1 读取 | BASE 读取 | 切回后写入 | 写入下游推送 |
| --- | --- | --- | --- | --- | --- | --- |
| order | 200 | 一致 | 200 | 200 | 200 | acked |
| payment | 200 | 一致 | 200 | 200 | 200 | acked |
| inventory | 200 | 一致 | 200 | 200 | 200 | acked |


### 3.5 gated 完整事件时间线

| 相对时间 | 阶段 | 事件 | 关键数据（截断） |
| --- | --- | --- | --- |
| 1.093s | setup | topology_ready | {"ports": {"mode": "gated", "base": 18080, "director": 18080, "downstream": 18081, "origin": {"order": 18091, "payment": 18092, "inventory": 18093}, "recovery": {"order": 18101, "payment": 18102, "inventory": 18103}}} |
| 1.119s | baseline | traffic_pointer=origin | {} |
| 1.915s | baseline | baseline writes checkpoint-shipped to recovery | {} |
| 2.466s | incident_pre | class-C writes pushed+acked and checkpoint-shipped to recovery | {"responses": {"order": {"c1": {"status": 200, "push": {"state": "acked", "detail": {"ok": true, "duplicate": false, "idem_key": "idem-order-c1", "effect_hash": "70080f8439fd6739"}}}, "c2": {"status": 200, "push": {"stat… |
| 4.808s | incident_pre | class-U writes committed on origin but push unconfirmed before loss | {"u_info": {"order": {"u1": {"status": 200, "push": {"state": "unknown", "detail": "push timeout; downstream may have applied it"}, "origin_hash": "db566e000cfc9e06", "idem": "idem-order-u1"}, "u2": {"status": 200, "push… |
| 4.93s | incident_pre | checkpoint_gap_before_loss | {"checkpoint_gap": {"order": {"head_seq": 6, "checkpoint_seq": 4}, "payment": {"head_seq": 6, "checkpoint_seq": 4}, "inventory": {"head_seq": 6, "checkpoint_seq": 4}}} |
| 5.382s | outage | origin site processes stopped (simulated loss of contact) | {"origin_listening_before_stop": {"order": true, "payment": true, "inventory": true}, "origin_listening_after_stop": {"order": false, "payment": false, "inventory": false}} |
| 5.392s | failover | traffic pointer switched origin -> recovery | {"switch_seq": 2} |
| 5.829s | recovery_window | recovery served P writes + U1 retry collision + R1; checkpoint published | {"recovery_info": {"order": {"p1": {"status": 200, "push": {"state": "acked", "detail": {"ok": true, "duplicate": false, "idem_key": "idem-order-p1", "effect_hash": "68447db6fd218bd8"}}}, "p2": {"status": 200, "push": {"… |
| 6.115s | early_return | origin became reachable EARLY (health 200) while recovery still holds traffic; it is running stale release | {"health": {"order": true, "payment": true, "inventory": true}, "downstream": true, "origin_release": "26.10/1490"} |
| 6.334s | gate | gate_evaluation | {"trigger": "early_return_health_ok", "cutback_allowed": false, "blockers": ["order: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'", "order: schema_too_old: origin_schema=1 < pointer_schema=2", "order: po… |
| 6.335s | early_return | key_evidence | {"message": "健康探测全部成功，但切回门限被发布指针/检查点/对账阻断——存活不是完成", "blockers": ["order: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'", "order: schema_too_old: origin_schema=1 < pointer_schema=2", "order: pointer_epoch_… |
| 6.869s | gate | gate_evaluation | {"trigger": "poll_while_stale", "cutback_allowed": false, "blockers": ["order: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'", "order: schema_too_old: origin_schema=1 < pointer_schema=2", "order: pointer_… |
| 6.977s | remediate_release | origin release aligned to release pointer | {"pointer_release": "26.11/1522", "epoch": 7} |
| 7.079s | gate | gate_evaluation | {"trigger": "after_release_align", "cutback_allowed": false, "blockers": ["order: missing_recovery_write_ids=4: ['W-ORDER-P1', 'W-ORDER-P2', 'W-ORDER-R1', 'W-ORDER-RETRY-U1']", "order: checkpoint_marker_invalid: marker_s… |
| 7.732s | remediate_checkpoint | reverse replay complete; checkpoint markers advanced; same-key divergence quarantined | {"replay_results": {"order": [{"status": "duplicate", "write_id": "W-ORDER-BASE1", "biz_key": "ORD-BASE-1"}, {"status": "duplicate", "write_id": "W-ORDER-BASE2", "biz_key": "ORD-BASE-2"}, {"status": "duplicate", "write_i… |
| 7.848s | gate | gate_evaluation | {"trigger": "after_checkpoint_catchup", "cutback_allowed": false, "blockers": ["order: origin_only_unconfirmed_push@ORD-U2", "order: manual_decision_pending:order:ORD-U1(divergent_same_key)", "order: manual_decision_pend… |
| 7.85s | reconcile | 3 个业务键须人工决定（来自 9 条冲突表现） | {"manual_keys": ["order:ORD-U1", "payment:PAY-U1", "inventory:INV-U1"], "manual_findings": [{"id": "order:ORD-U1:divergent_same_key", "service": "order", "biz_key": "ORD-U1", "kind": "divergent_same_key", "severity": "ma… |
| 8.751s | manual | scripted operator verdicts recorded | {} |
| 9.12s | manual | divergence adopted on origin; stale downstream effects compensated; U2 re-pushed | {} |
| 9.237s | gate | gate_evaluation | {"trigger": "all_gates_green_after_manual", "cutback_allowed": true, "blockers": [], "liveness_all": true} |
| 9.237s | gate | 三信号全部 PASS 且人工项已裁决执行 —— 首次满足切回条件 | {"eligible_elapsed_s": 9.237, "reachable_elapsed_s": 6.115, "reachable_to_eligible_s": 3.122} |
| 9.248s | cutback | traffic pointer recovery -> origin (gated) | {"switch_seq": 3} |
| 10.016s | cutback | post-cutback reads return canonical data; new writes land on origin and push acked | {"verify": {"order": {"u1_status": 200, "u1_hash": "517929cc7b1dcaa1", "u1_expected_retry_hash": "517929cc7b1dcaa1", "p1_status": 200, "base_status": 200, "after_cb_status": 200, "after_cb_push": "acked", "post_cutback_c… |
| 10.125s | gate | gate_evaluation | {"trigger": "post_cutback_reconciliation", "cutback_allowed": true, "blockers": [], "liveness_all": true} |
| 10.125s | done | gated drill finished | {"cutback_allowed_post": true, "final_totals": {"blocking": 0, "manual": 0, "divergent": 0, "recovery_only": 0, "duplicate_effect": 0}} |


## 4. 对照演练（direct）：原站一恢复可达就只凭存活探测直接切回

| 锚点 | 含义 | 相对时间 |
| --- | --- | --- |
| origin_reachable | 原站提前可达（陈旧 26.10/1490，health 200） | 8.424s |
| naive_cutback_executed | 仅凭 /health 立即把流量切回原站 | 8.562s |
| observe_done | 切回后业务观测完成 | 8.831s |
| direct_complete | 事后对账完成（不修复） | 8.94s |


切换时刻同步采集的三信号判定：`cutback_allowed=False`，阻断原因 33 条（工具当时若拦截即可避免事故）：

- `order: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'`
- `order: schema_too_old: origin_schema=1 < pointer_schema=2`
- `order: pointer_epoch_stale: origin_epoch=6 < pointer_epoch=7`
- `payment: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'`
- `payment: schema_too_old: origin_schema=1 < pointer_schema=2`
- `payment: pointer_epoch_stale: origin_epoch=6 < pointer_epoch=7`
- `inventory: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'`
- `inventory: schema_too_old: origin_schema=1 < pointer_schema=2`
- `inventory: pointer_epoch_stale: origin_epoch=6 < pointer_epoch=7`
- `order: missing_recovery_write_ids=4: ['W-ORDER-P1', 'W-ORDER-P2', 'W-ORDER-R1', 'W-ORDER-RETRY-U1']`
- `order: checkpoint_marker_invalid: marker_seq=4 head_seq=6 wal=busy=0 log=0 checkpointed=0`
- `payment: missing_recovery_write_ids=4: ['W-PAYMENT-P1', 'W-PAYMENT-P2', 'W-PAYMENT-R1', 'W-PAYMENT-RETRY-U1']`
- `payment: checkpoint_marker_invalid: marker_seq=4 head_seq=6 wal=busy=0 log=0 checkpointed=0`
- `inventory: missing_recovery_write_ids=4: ['W-INVENTORY-P1', 'W-INVENTORY-P2', 'W-INVENTORY-R1', 'W-INVENTORY-RETRY-U1']`
- `inventory: checkpoint_marker_invalid: marker_seq=4 head_seq=6 wal=busy=0 log=0 checkpointed=0`
- `order: recovery_only@ORD-P1`
- `order: recovery_only@ORD-P2`
- `order: recovery_only@ORD-R1`
- `order: origin_only_unconfirmed_push@ORD-U2`
- `order: manual_decision_pending:order:ORD-U1(divergent_same_key)`
- `order: manual_decision_pending:order:ORD-U1(downstream_duplicate_effect)`
- `payment: recovery_only@PAY-P1`
- `payment: recovery_only@PAY-P2`
- `payment: recovery_only@PAY-R1`
- `payment: origin_only_unconfirmed_push@PAY-U2`

### 4.1 切回后逐服务观测

| 服务 | 观测 | 业务键 | HTTP | 预期 | 错误码 |
| --- | --- | --- | --- | --- | --- |
| order | base1 | ORD-BASE-1 | 200 | 200 |  |
| order | c1 | ORD-C1 | 200 | 200 |  |
| order | u1 | ORD-U1 | 200 | 200 but ORIGIN stale hash |  |
| order | p1 | ORD-P1 | 404 | 404 missing on origin | record_not_found |
| order | r1 | ORD-R1 | 404 | 404 missing on origin | record_not_found |
| order | write_schema_v2 | ORDER-DIRECT-V2 | 422 | 200 | release_schema_incompatible |
| order | write_schema_v1 | ORDER-DIRECT-V1 | 200 | 200 |  |
| payment | base1 | PAY-BASE-1 | 200 | 200 |  |
| payment | c1 | PAY-C1 | 200 | 200 |  |
| payment | u1 | PAY-U1 | 200 | 200 but ORIGIN stale hash |  |
| payment | p1 | PAY-P1 | 404 | 404 missing on origin | record_not_found |
| payment | r1 | PAY-R1 | 404 | 404 missing on origin | record_not_found |
| payment | write_schema_v2 | PAYMENT-DIRECT-V2 | 422 | 200 | release_schema_incompatible |
| payment | write_schema_v1 | PAYMENT-DIRECT-V1 | 200 | 200 |  |
| inventory | base1 | INV-BASE-1 | 200 | 200 |  |
| inventory | c1 | INV-C1 | 200 | 200 |  |
| inventory | u1 | INV-U1 | 200 | 200 but ORIGIN stale hash |  |
| inventory | p1 | INV-P1 | 404 | 404 missing on origin | record_not_found |
| inventory | r1 | INV-R1 | 404 | 404 missing on origin | record_not_found |
| inventory | write_schema_v2 | INVENTORY-DIRECT-V2 | 422 | 200 | release_schema_incompatible |
| inventory | write_schema_v1 | INVENTORY-DIRECT-V1 | 200 | 200 |  |


### 4.2 直接切回复现的冲突目录

| 严重度 | 层次 | 服务 | 冲突类型 | 业务键 | 证据 | 影响 |
| --- | --- | --- | --- | --- | --- | --- |
| high | reconciliation | inventory | divergent_same_key | INV-U1 | 直接切回后对账发现 inventory:INV-U1:divergent_same_key | 同一业务键在原站与恢复站存在不同载荷（失联前未确认写入与故障期重试碰撞），自动化不得静默覆盖，须人工裁决保留哪一份 |
| high | reconciliation | inventory | downstream_duplicate_effect | INV-U1 | 直接切回后对账发现 inventory:INV-U1:downstream_duplicate_effect | 下游同一业务键存在多条未冲正效果（至少一条来自失联前未确认推送、一条来自故障期重试），直接切回会让结算/履约重复执行，须人工冲正 |
| high | user_visible | inventory | recovery_write_invisible_after_direct_cutback | INV-P1 | 经 director 读 /inventory/records/INV-P1 → HTTP 404（record_not_found） | 恢复窗口已提交且已确认推送下游的写入，切回陈旧原站后业务读不到，等同于数据丢失 |
| high | user_visible | inventory | recovery_write_invisible_after_direct_cutback | INV-R1 | 经 director 读 /inventory/records/INV-R1 → HTTP 404（record_not_found） | 恢复窗口已提交且已确认推送下游的写入，切回陈旧原站后业务读不到，等同于数据丢失 |
| high | user_visible | inventory | release_incompatible_write_rejected | INVENTORY-DIRECT-V2 | 切回后 POST 新 schema 写入 → HTTP 422 release_schema_incompatible；write schema_version=2 > loaded 26.10/1490 schema=1 | 发布指针未对齐就切回，旧版本拒绝新 schema 写入，切回动作本身造成业务故障 |
| high | user_visible | inventory | stale_divergent_record_served | INV-U1 | 切回后读到 U1 hash=e315ad0fc0ea08b1，与原站失联前旧值一致=True；恢复站重试规范值 hash=12e56643635b4aff | 业务读到失联前未确认的旧载荷（金额 100），而下游已确认重试载荷（金额 120），对账不一致 |
| high | reconciliation | order | divergent_same_key | ORD-U1 | 直接切回后对账发现 order:ORD-U1:divergent_same_key | 同一业务键在原站与恢复站存在不同载荷（失联前未确认写入与故障期重试碰撞），自动化不得静默覆盖，须人工裁决保留哪一份 |
| high | reconciliation | order | downstream_duplicate_effect | ORD-U1 | 直接切回后对账发现 order:ORD-U1:downstream_duplicate_effect | 下游同一业务键存在多条未冲正效果（至少一条来自失联前未确认推送、一条来自故障期重试），直接切回会让结算/履约重复执行，须人工冲正 |
| high | user_visible | order | recovery_write_invisible_after_direct_cutback | ORD-P1 | 经 director 读 /order/records/ORD-P1 → HTTP 404（record_not_found） | 恢复窗口已提交且已确认推送下游的写入，切回陈旧原站后业务读不到，等同于数据丢失 |
| high | user_visible | order | recovery_write_invisible_after_direct_cutback | ORD-R1 | 经 director 读 /order/records/ORD-R1 → HTTP 404（record_not_found） | 恢复窗口已提交且已确认推送下游的写入，切回陈旧原站后业务读不到，等同于数据丢失 |
| high | user_visible | order | release_incompatible_write_rejected | ORDER-DIRECT-V2 | 切回后 POST 新 schema 写入 → HTTP 422 release_schema_incompatible；write schema_version=2 > loaded 26.10/1490 schema=1 | 发布指针未对齐就切回，旧版本拒绝新 schema 写入，切回动作本身造成业务故障 |
| high | user_visible | order | stale_divergent_record_served | ORD-U1 | 切回后读到 U1 hash=db566e000cfc9e06，与原站失联前旧值一致=True；恢复站重试规范值 hash=517929cc7b1dcaa1 | 业务读到失联前未确认的旧载荷（金额 100），而下游已确认重试载荷（金额 120），对账不一致 |
| high | reconciliation | payment | divergent_same_key | PAY-U1 | 直接切回后对账发现 payment:PAY-U1:divergent_same_key | 同一业务键在原站与恢复站存在不同载荷（失联前未确认写入与故障期重试碰撞），自动化不得静默覆盖，须人工裁决保留哪一份 |
| high | reconciliation | payment | downstream_duplicate_effect | PAY-U1 | 直接切回后对账发现 payment:PAY-U1:downstream_duplicate_effect | 下游同一业务键存在多条未冲正效果（至少一条来自失联前未确认推送、一条来自故障期重试），直接切回会让结算/履约重复执行，须人工冲正 |
| high | user_visible | payment | recovery_write_invisible_after_direct_cutback | PAY-P1 | 经 director 读 /payment/records/PAY-P1 → HTTP 404（record_not_found） | 恢复窗口已提交且已确认推送下游的写入，切回陈旧原站后业务读不到，等同于数据丢失 |
| high | user_visible | payment | recovery_write_invisible_after_direct_cutback | PAY-R1 | 经 director 读 /payment/records/PAY-R1 → HTTP 404（record_not_found） | 恢复窗口已提交且已确认推送下游的写入，切回陈旧原站后业务读不到，等同于数据丢失 |
| high | user_visible | payment | release_incompatible_write_rejected | PAYMENT-DIRECT-V2 | 切回后 POST 新 schema 写入 → HTTP 422 release_schema_incompatible；write schema_version=2 > loaded 26.10/1490 schema=1 | 发布指针未对齐就切回，旧版本拒绝新 schema 写入，切回动作本身造成业务故障 |
| high | user_visible | payment | stale_divergent_record_served | PAY-U1 | 切回后读到 U1 hash=161c989031b7a0ef，与原站失联前旧值一致=True；恢复站重试规范值 hash=c2fd00bb6251775b | 业务读到失联前未确认的旧载荷（金额 100），而下游已确认重试载荷（金额 120），对账不一致 |
| medium | reconciliation | inventory | origin_only_unconfirmed_push | INV-U2 | 直接切回后对账发现 inventory:INV-U2:origin_only_unconfirmed_push | 原站有已提交记录但下游推送未成功；检查点追平后重投发件箱即可自动收敛 |
| medium | data | inventory | post_cutback_write_creates_new_divergence | INVENTORY-DIRECT-V1 | schema=1 写入被陈旧原站接受并推送下游；恢复站不存在该键 | 切回后新流量只落在陈旧原站，制造新的站点分叉，后续再切回会再次冲突 |
| medium | reconciliation | inventory | recovery_only | INV-P1 | 直接切回后对账发现 inventory:INV-P1:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |
| medium | reconciliation | inventory | recovery_only | INV-P2 | 直接切回后对账发现 inventory:INV-P2:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |
| medium | reconciliation | inventory | recovery_only | INV-R1 | 直接切回后对账发现 inventory:INV-R1:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |
| medium | reconciliation | order | origin_only_unconfirmed_push | ORD-U2 | 直接切回后对账发现 order:ORD-U2:origin_only_unconfirmed_push | 原站有已提交记录但下游推送未成功；检查点追平后重投发件箱即可自动收敛 |
| medium | data | order | post_cutback_write_creates_new_divergence | ORDER-DIRECT-V1 | schema=1 写入被陈旧原站接受并推送下游；恢复站不存在该键 | 切回后新流量只落在陈旧原站，制造新的站点分叉，后续再切回会再次冲突 |
| medium | reconciliation | order | recovery_only | ORD-P1 | 直接切回后对账发现 order:ORD-P1:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |
| medium | reconciliation | order | recovery_only | ORD-P2 | 直接切回后对账发现 order:ORD-P2:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |
| medium | reconciliation | order | recovery_only | ORD-R1 | 直接切回后对账发现 order:ORD-R1:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |
| medium | reconciliation | payment | origin_only_unconfirmed_push | PAY-U2 | 直接切回后对账发现 payment:PAY-U2:origin_only_unconfirmed_push | 原站有已提交记录但下游推送未成功；检查点追平后重投发件箱即可自动收敛 |
| medium | data | payment | post_cutback_write_creates_new_divergence | PAYMENT-DIRECT-V1 | schema=1 写入被陈旧原站接受并推送下游；恢复站不存在该键 | 切回后新流量只落在陈旧原站，制造新的站点分叉，后续再切回会再次冲突 |
| medium | reconciliation | payment | recovery_only | PAY-P1 | 直接切回后对账发现 payment:PAY-P1:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |
| medium | reconciliation | payment | recovery_only | PAY-P2 | 直接切回后对账发现 payment:PAY-P2:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |
| medium | reconciliation | payment | recovery_only | PAY-R1 | 直接切回后对账发现 payment:PAY-R1:recovery_only | 恢复站故障期写入尚未反向复制到原站；若此刻直接切回，该记录在原站不可见 |


### 4.3 direct 完整事件时间线

| 相对时间 | 阶段 | 事件 | 关键数据（截断） |
| --- | --- | --- | --- |
| 2.105s | setup | topology_ready | {"ports": {"mode": "direct", "base": 18280, "director": 18280, "downstream": 18281, "origin": {"order": 18291, "payment": 18292, "inventory": 18293}, "recovery": {"order": 18301, "payment": 18302, "inventory": 18303}}} |
| 2.115s | baseline | traffic_pointer=origin | {} |
| 3.335s | baseline | baseline writes checkpoint-shipped to recovery | {} |
| 4.425s | incident_pre | class-C writes pushed+acked and checkpoint-shipped to recovery | {"responses": {"order": {"c1": {"status": 200, "push": {"state": "acked", "detail": {"ok": true, "duplicate": false, "idem_key": "idem-order-c1", "effect_hash": "70080f8439fd6739"}}}, "c2": {"status": 200, "push": {"stat… |
| 6.698s | incident_pre | class-U writes committed on origin but push unconfirmed before loss | {"u_info": {"order": {"u1": {"status": 200, "push": {"state": "unknown", "detail": "push timeout; downstream may have applied it"}, "origin_hash": "db566e000cfc9e06", "idem": "idem-order-u1"}, "u2": {"status": 200, "push… |
| 6.718s | incident_pre | checkpoint_gap_before_loss | {"checkpoint_gap": {"order": {"head_seq": 6, "checkpoint_seq": 4}, "payment": {"head_seq": 6, "checkpoint_seq": 4}, "inventory": {"head_seq": 6, "checkpoint_seq": 4}}} |
| 7.129s | outage | origin site processes stopped (simulated loss of contact) | {"origin_listening_before_stop": {"order": true, "payment": true, "inventory": true}, "origin_listening_after_stop": {"order": false, "payment": false, "inventory": false}} |
| 7.138s | failover | traffic pointer switched origin -> recovery | {"switch_seq": 2} |
| 8.13s | recovery_window | recovery served P writes + U1 retry collision + R1; checkpoint published | {"recovery_info": {"order": {"p1": {"status": 200, "push": {"state": "acked", "detail": {"ok": true, "duplicate": false, "idem_key": "idem-order-p1", "effect_hash": "68447db6fd218bd8"}}}, "p2": {"status": 200, "push": {"… |
| 8.424s | early_return | origin reachable (stale release); naive operator treats health 200 as completion | {"health": {"origin:order": true, "recovery:order": true, "origin:payment": true, "recovery:payment": true, "origin:inventory": true, "recovery:inventory": true, "director": true, "downstream": true}} |
| 8.551s | gate | gate_evaluation | {"trigger": "direct:evidence_at_health_trigger", "cutback_allowed": false, "blockers": ["order: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'", "order: schema_too_old: origin_schema=1 < pointer_schema=2",… |
| 8.562s | direct_cutback | traffic switched recovery -> origin immediately on liveness only | {"switch_seq": 3, "gates_would_block": true, "blockers": ["order: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'", "order: schema_too_old: origin_schema=1 < pointer_schema=2", "order: pointer_epoch_stale: … |
| 8.831s | direct_observe | post-direct-cutback observations collected | {"observations": [{"service": "order", "biz_keys": {"base1": {"key": "ORD-BASE-1", "status": 200, "ok": true, "expect": "200", "payload_hash": "02e7c43f61496776", "error": null, "response_excerpt": {"ok": true, "record":… |
| 8.94s | gate | gate_evaluation | {"trigger": "direct:post_cutback_reconciliation", "cutback_allowed": false, "blockers": ["order: release_mismatch: origin='26.10/1490' != pointer='26.11/1522'", "order: schema_too_old: origin_schema=1 < pointer_schema=2"… |
| 8.94s | done | direct comparison drill finished | {"cutback_allowed_post": false, "totals": {"blocking": 12, "manual": 6, "divergent": 3, "recovery_only": 9, "duplicate_effect": 3}, "observations": [{"service": "order", "biz_keys": {"base1": {"key": "ORD-BASE-1", "statu… |


## 5. 冲突差分：规范演练相比“直接切回”多出/拦下了什么

两种模式使用**完全相同的确定性种子剧本**（同一批键位、同一故障脚本、同一时序），唯一差别是切回决策依据：gated 用三信号门限 + 人工裁决；direct 只用存活探测。

| 差分项 | direct（直接切回） | gated（本工具规范演练） |
| --- | --- | --- |
| 切回时机 | 健康后 0.138s 立即切 | 可达后 3.122s 才合格、3.133s 执行 |
| 发布指针冲突 | 旧版本承载流量，schema-v2 写入 422（3 服务 ×1） | 先对齐指针再切，无 422 |
| 检查点缺口 | 恢复窗口 P/R 等写入在原站 404（3 服务 ×2 类键） | 反向重放追平，切回后全部可读 |
| 同键异值 U1 | 原站旧载荷对外服务，重试新载荷被遮蔽 | 对账拦截 → 人工裁决采纳恢复值 → 原站成为规范值 |
| 下游重复效果 | U1 两条未冲正效果并存，结算/履约可能重复执行 | 识别重复 → 人工裁决 → 冲正失联前旧效果 |
| 未确认 U2 | failed 发件箱无人重投，下游缺记录 | 检查点/对账识别后重投 ack，自动收敛 |
| 切回后新分叉 | schema-v1 写入只落陈旧原站 | 切回目标已对齐，写入路径一致 |
| 最终未决项 | 阻塞 12 / 人工 6 | 阻塞 0 / 人工 0（仅剩 info 级收敛/补偿标记） |


**direct 独有的冲突/故障条目共 33 项**（机器可读：`comparison.json` 的 `extra_conflicts_only_in_direct`）。

gated 在切回**之前**就捕获并处置的潜在冲突键：inventory:INV-U1, order:ORD-U1, payment:PAY-U1；切回前对账总计 {'recovery_only': 0, 'blocking': 3, 'manual_findings': 9}。

## 6. 如何复现与验证

```bash
# 一键：构建两套同种子演练 + 对照 + 生成本报告（约 15~30 秒）
bash run_drill.sh

# 或分步
python3 -m recovery_drill.cli run --mode all
python3 -m recovery_drill.cli run --mode gated   # 只跑规范演练
python3 -m recovery_drill.cli run --mode direct  # 只跑存活直切对照

# 单元/HTTP 测试
python3 -m unittest discover -s tests -v
```

关键产物：

- `drill-runs/<run-id>/DRILL_REPORT.md` —— 本报告
- `drill-runs/<run-id>/comparison.json` —— 结构化冲突差分与计时
- `drill-runs/<run-id>/gated|direct/summary.json` —— 单次演练完整结果
- `drill-runs/<run-id>/gated|direct/gate-evaluations.jsonl` —— 每次门限评估原始记录
- `drill-runs/<run-id>/gated|direct/events.jsonl` / `client-traffic.jsonl` —— 事件与流量留痕
- `drill-runs/<run-id>/gated|direct/reconciliation-*.json` —— 各阶段三方对账
- `drill-runs/<run-id>/gated/manual-decisions.json`、`conflicts.json` —— 人工决定清单与冲突
- `drill-runs/latest` 指向最近一次运行；仓库根 `DRILL_REPORT.md` 为最近一次报告副本

## 7. 设计边界

- 本工具是**演练/校验框架**：三个替身服务与原站、下游均为 loopback 上的确定性模拟实现，故障通过停止进程、下游脚本（silent_apply/reject/once）与陈旧发布参数注入，不触碰真实系统。
- 三信号的判定逻辑（`gates.py`、`reconcile.py`）与进程/HTTP 解耦，可对真实环境的发布指针文件、检查点标记、对账 API 替换采集层后复用同一套推导规则。
- 脚本化的“人工裁决”仅用于让演练走完全流程；真实使用时 `manual-decisions.json` 必须由值班人员填写，工具不会对同键异值数据自动择一覆盖。
