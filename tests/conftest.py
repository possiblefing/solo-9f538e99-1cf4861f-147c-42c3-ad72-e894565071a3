"""端到端测试的公共环境配置。

在导入应用前注入隔离的数据目录与较短的清理等待超时。
"""
from __future__ import annotations

import os
import tempfile

os.environ.setdefault("RERUN_DATA_DIR", tempfile.mkdtemp(prefix="rerun-e2e-"))
os.environ.setdefault("RERUN_TEARDOWN_WAIT_TIMEOUT", "30")
os.environ.setdefault("RERUN_KILL_GRACE", "5")
