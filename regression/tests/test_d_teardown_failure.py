"""清理阶段报错的用例：本体通过，但结果必须是 failed（failure_phase=teardown）。"""
import time


def test_body_passes_but_teardown_fails(session_resource, failing_teardown, orders_db):
    time.sleep(0.3)
    assert 2 * 3 == 6
