#!/usr/bin/env bash
# 端到端自测：真实启动 pytest 子进程，覆盖清理失败与中断续跑
set -euo pipefail
cd "$(dirname "$0")/.."
export RERUN_TEARDOWN_WAIT_TIMEOUT="${RERUN_TEARDOWN_WAIT_TIMEOUT:-30}"
exec .venv/bin/python -m pytest tests/ -v "$@"
