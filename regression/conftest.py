"""内置回归套件的公共 fixture。

- ``session_resource``：带耗时的会话级 fixture，setup/teardown 都有真实耗时，
  且用 yield 风格，能演示“会话级资源在全部用例结束后才清理”。
- ``waits_in_teardown``：用例自身的清理阶段会阻塞，直到 API 侧创建
  ``teardown_release.flag`` 放行（或超时），用于验证“可查询是否已到清理阶段”。
- ``failing_teardown``：清理阶段必然抛错，用于验证“清理报错算该项失败”。
"""
from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

TEARDOWN_WAIT_TIMEOUT = float(os.getenv("RERUN_TEARDOWN_WAIT_TIMEOUT", "300"))
POLL_INTERVAL = 0.2


def _round_dir(pytestconfig: pytest.Config) -> Path | None:
    value = pytestconfig.getoption("--round-dir", skip=True)
    return Path(value) if value else None


@pytest.fixture(scope="session")
def session_resource(pytestconfig: pytest.Config):
    """带耗时的会话级 fixture：只初始化一次，全部用例结束后统一清理。"""
    setup_start = time.monotonic()
    time.sleep(0.3)  # 模拟建立昂贵资源（数据库/集群连接等）
    round_dir = _round_dir(pytestconfig)
    if round_dir is not None:
        with (round_dir / "events.log").open("a", encoding="utf-8") as fh:
            fh.write(
                '{"event": "session_fixture_setup_done", '
                f'"duration": {round(time.monotonic() - setup_start, 4)}}}\n'
            )
    yield {"name": "session-resource", "setup_at": setup_start}

    # 会话级清理：所有用例（含其自身 teardown）结束后才执行
    time.sleep(0.3)  # 模拟释放资源的耗时
    if round_dir is not None:
        with (round_dir / "events.log").open("a", encoding="utf-8") as fh:
            fh.write('{"event": "session_fixture_teardown_done"}\n')


@pytest.fixture()
def waits_in_teardown(request: pytest.FixtureRequest, pytestconfig: pytest.Config):
    yield
    # ---- 清理阶段：落标记后等待 API 放行 ----
    round_dir = _round_dir(pytestconfig)
    if round_dir is None:
        return
    wait_flag = round_dir / "teardown_wait.flag"
    release_flag = round_dir / "teardown_release.flag"
    node_id = request.node.nodeid
    wait_flag.write_text(node_id, encoding="utf-8")
    with (round_dir / "events.log").open("a", encoding="utf-8") as fh:
        fh.write(
            '{"event": "teardown_waiting", '
            f'"node_id": "{node_id}"}}\n'
        )

    deadline = time.monotonic() + TEARDOWN_WAIT_TIMEOUT
    while time.monotonic() < deadline:
        if release_flag.exists():
            break
        time.sleep(POLL_INTERVAL)

    wait_flag.unlink(missing_ok=True)
    with (round_dir / "events.log").open("a", encoding="utf-8") as fh:
        fh.write(
            '{"event": "teardown_resumed", '
            f'"node_id": "{node_id}", '
            f'"timed_out": {str(not release_flag.exists()).lower()}}}\n'
        )
    if not release_flag.exists():
        raise AssertionError(
            f"{node_id} 清理阶段等待超时（{TEARDOWN_WAIT_TIMEOUT}s）"
        )


@pytest.fixture()
def failing_teardown():
    yield
    # 清理阶段报错：按需求应记为该用例失败，即便用例本体断言通过
    raise RuntimeError("模拟清理阶段失败：资源释放出错")
