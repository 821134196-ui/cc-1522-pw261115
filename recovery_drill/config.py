"""全局常量与拓扑端口/路径配置。"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
RUNS_ROOT = REPO_ROOT / "drill-runs"

# 发布指针中的当前版本（与环境标签 26.11/1522 对齐）
CURRENT_RELEASE = "26.11/1522"
CURRENT_EPOCH = 7
CURRENT_SCHEMA = 2

# 原站“提前可达”时以陈旧镜像/旧发布重启所报告的版本
STALE_RELEASE = "26.10/1490"
STALE_EPOCH = 6
STALE_SCHEMA = 1

# 时序参数（秒）
HEALTH_TIMEOUT_S = 15.0
HEALTH_INTERVAL_S = 0.25
HTTP_TIMEOUT_S = 12.0
PUSH_TIMEOUT_S = 0.7          # 业务服务推下游的超时（模拟 ACK 丢失/未知）
SILENT_ACK_DELAY_S = 1.2      # 下游 silent_apply 规则：先落库再延迟应答
GATE_POLL_S = 0.4
MANUAL_REVIEW_DELAY_S = 0.9   # 脚本化“人工裁决”的模拟审阅耗时


@dataclass(frozen=True)
class ServiceSpec:
    key: str
    label: str
    prefix: str          # 业务键前缀
    index: int


SERVICES: list[ServiceSpec] = [
    ServiceSpec("order", "订单替身服务", "ORD", 0),
    ServiceSpec("payment", "支付替身服务", "PAY", 1),
    ServiceSpec("inventory", "库存替身服务", "INV", 2),
]
SERVICE_KEYS = [s.key for s in SERVICES]


@dataclass(frozen=True)
class ModePorts:
    mode: str
    base: int
    director: int
    downstream: int
    origin: dict[str, int]
    recovery: dict[str, int]

    def origin_url(self, service: str) -> str:
        return f"http://127.0.0.1:{self.origin[service]}"

    def recovery_url(self, service: str) -> str:
        return f"http://127.0.0.1:{self.recovery[service]}"

    @property
    def director_url(self) -> str:
        return f"http://127.0.0.1:{self.director}"

    @property
    def downstream_url(self) -> str:
        return f"http://127.0.0.1:{self.downstream}"


PORT_BASE = {"gated": 18080, "direct": 18280}


def ports_for(mode: str) -> ModePorts:
    if mode not in PORT_BASE:
        raise ValueError(f"unknown mode {mode!r}")
    base = PORT_BASE[mode]
    origin = {s.key: base + 11 + s.index for s in SERVICES}
    recovery = {s.key: base + 21 + s.index for s in SERVICES}
    return ModePorts(
        mode=mode,
        base=base,
        director=base + 0,
        downstream=base + 1,
        origin=origin,
        recovery=recovery,
    )


def new_run_id() -> str:
    from datetime import datetime

    return datetime.now().strftime("%Y%m%d-%H%M%S")
