#!/usr/bin/env bash
# 端到端自测：真实启动 pytest 子进程，真实备库、改表与提交订单更新
set -euo pipefail
cd "$(dirname "$0")/.."
export RERUN_TEARDOWN_WAIT_TIMEOUT="${RERUN_TEARDOWN_WAIT_TIMEOUT:-30}"
if [ -x .venv/bin/python ]; then
  py=.venv/bin/python
else
  py="${PYTHON:-python3}"
fi
exec "$py" -m pytest tests/ -v "$@"
