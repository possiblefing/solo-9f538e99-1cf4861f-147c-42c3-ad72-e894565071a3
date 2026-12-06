"""清理阶段等待的用例：teardown 会阻塞直到 API 放行。"""
import time


def test_waits_during_teardown(session_resource, waits_in_teardown, orders_db):
    time.sleep(0.3)
    assert True
