"""运行期配置，全部可由环境变量覆盖，便于容器与测试使用。"""
from __future__ import annotations

import os
import sys
from pathlib import Path

# 轮次数据（结果分片、事件、状态）的根目录
DATA_DIR = Path(os.getenv("RERUN_DATA_DIR", "/workspace/data"))
# 内置回归用例目录（包含 conftest.py / pytest_rerun_plugin.py）
REGRESSION_DIR = Path(os.getenv("RERUN_REGRESSION_DIR", "/workspace/regression"))
# 子进程中运行 pytest 的解释器；默认使用当前解释器（容器 / venv 均适用）
PYTHON_BIN = os.getenv("RERUN_PYTHON_BIN") or sys.executable

# 清理阶段等待标记的最长时间（秒），超时后该用例按失败处理
TEARDOWN_WAIT_TIMEOUT = float(os.getenv("RERUN_TEARDOWN_WAIT_TIMEOUT", "300"))
# 终止子进程时，SIGTERM 后等待多久升级为 SIGKILL
KILL_GRACE_SECONDS = float(os.getenv("RERUN_KILL_GRACE", "10"))

ROUND_FILE = "round.json"
EVENTS_FILE = "events.log"
RESULT_SHARD_GLOB = "results-*.jsonl"
COLLECTION_FILE = "all_node_ids.json"
TEARDOWN_WAIT_FLAG = "teardown_wait.flag"
TEARDOWN_RELEASE_FLAG = "teardown_release.flag"

# 样例订单基准
ACTIVE_BASELINE_FILE = "active_baseline"
BASELINE_FILE = "baseline.json"
BASELINE_DB_FILE = "orders.db"
# 子进程通过该环境变量拿到“本轮本次执行”的独占库配置
ROUND_CONFIG_ENV = "RERUN_ROUND_CONFIG"
ROUND_CONFIG_FILE = "run-{seq}.json"
