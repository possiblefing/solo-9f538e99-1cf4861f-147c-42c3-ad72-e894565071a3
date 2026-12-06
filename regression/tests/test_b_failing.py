"""用例本体失败：call 阶段失败，结果在 teardown 结束后定稿为 failed。"""
import time


def test_assertion_failure(session_resource, orders_db):
    time.sleep(0.4)
    assert session_resource["name"] == "wrong-name", "预期内的断言失败"
