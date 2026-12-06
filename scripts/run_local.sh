#!/usr/bin/env bash
# 本地开发启动（不使用 Docker）：创建虚拟环境并起服务
set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -d .venv ]; then
  python3 -m venv .venv
fi
.venv/bin/pip install -q -r requirements.txt

export RERUN_DATA_DIR="${RERUN_DATA_DIR:-$(pwd)/data}"
export RERUN_REGRESSION_DIR="${RERUN_REGRESSION_DIR:-$(pwd)/regression}"
export RERUN_TEARDOWN_WAIT_TIMEOUT="${RERUN_TEARDOWN_WAIT_TIMEOUT:-300}"
export RERUN_PYTHON_BIN="${RERUN_PYTHON_BIN:-$(pwd)/.venv/bin/python}"

exec .venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1
