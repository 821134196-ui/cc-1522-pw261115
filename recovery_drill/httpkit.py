"""极简 HTTP 客户端与 JSON handler 基件（仅用标准库）。"""
from __future__ import annotations

import json
import socket
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any


@dataclass
class HttpResponse:
    status: int
    data: Any
    text: str
    ok: bool
    error_kind: str = ""  # "" | "timeout" | "network" | "http"

    def json(self) -> Any:
        return self.data


def request(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    timeout: float = 12.0,
    headers: dict[str, str] | None = None,
) -> HttpResponse:
    """发起 JSON HTTP 请求；网络层错误不抛异常，返回 status=0 的响应。"""
    data = None
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        raw = exc.read() or b""
        status = exc.code
    except (socket.timeout, TimeoutError):
        return HttpResponse(0, None, "NETWORK_TIMEOUT", False, error_kind="timeout")
    except (urllib.error.URLError, ConnectionError, OSError) as exc:
        return HttpResponse(0, None, f"NETWORK_ERROR: {exc}", False, error_kind="network")
    text = raw.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(text) if text else None
    except json.JSONDecodeError:
        parsed = None
    return HttpResponse(status, parsed, text, 200 <= status < 300)


def get_json(url: str, timeout: float = 8.0) -> Any:
    resp = request("GET", url, timeout=timeout)
    if resp.data is None:
        raise RuntimeError(f"GET {url} failed: status={resp.status} text={resp.text[:300]}")
    return resp.data


def wait_health(url: str, timeout: float = 15.0, interval: float = 0.25) -> bool:
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = request("GET", url + "/health", timeout=2.0)
        if resp.ok and isinstance(resp.data, dict) and resp.data.get("ok"):
            return True
        time.sleep(interval)
    return False
