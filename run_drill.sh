#!/usr/bin/env bash
# 一键执行：三个本机替身服务的恢复演练（gated 规范演练 + direct 直接切回对照 + 报告）
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
export PYTHONPATH="$SCRIPT_DIR${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

echo "== recovery drill =="
echo "repo: $SCRIPT_DIR"
python3 -m recovery_drill.cli run --mode all "$@"
