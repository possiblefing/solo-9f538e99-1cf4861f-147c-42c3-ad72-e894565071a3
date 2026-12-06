"""普通通过用例（同时驱动会话级 fixture 的初始化与复用）。"""
import time


def test_ok_one(session_resource):
    time.sleep(0.4)
    assert session_resource["name"] == "session-resource"


def test_ok_two(session_resource):
    time.sleep(0.4)
    assert 1 + 1 == 2
