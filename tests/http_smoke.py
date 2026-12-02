# -*- coding: utf-8 -*-
"""HTTP/WSGI 级冒烟测试。

主路径用 Flask 测试客户端（完整经过路由、请求解析、JSON 编解码、
错误处理器），不引入子进程/连接池等环境干扰；
另附 test_real_gunicorn 用一次性 gunicorn 进程验证真实 TCP 服务。

用法：
    python tests/http_smoke.py
"""

import json
import os
import signal
import socket
import subprocess
import sys
import time
import unittest
import urllib.request
import urllib.error

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.web import create_app  # noqa: E402


class SmokeTest(unittest.TestCase):
    def setUp(self):
        # 每个用例独立 app => 独立引擎状态，互不污染
        self.app = create_app()
        self.client = self.app.test_client()

    def call(self, path, payload=None, method=None):
        # 显式 method 优先；否则有 payload 用 POST，无 payload 默认 GET。
        # 对 /api/step、/api/preset 这类无 body 写接口，调用方传 method="POST"。
        if method is None:
            method = "POST" if payload is not None else "GET"
        if method == "GET":
            resp = self.client.get(path)
        elif payload is None:
            resp = self.client.post(path)
        else:
            resp = self.client.post(path, json=payload)
        return resp.status_code, resp.get_json()

    def test_page_and_initial_state(self):
        resp = self.client.get("/")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("PFC 环网死锁演练台".encode(), resp.data)
        _, data = self.call("/api/state")
        self.assertTrue(data["ok"])
        self.assertEqual(data["state"]["phase"], "NORMAL")

    def test_inject_and_multi_hop(self):
        self.call("/api/reset", {"capacity": 3})
        _, data = self.call("/api/inject/ring",
                            {"fid": "F1", "hops": 3, "queue": 0})
        self.assertTrue(data["result"]["accepted"])
        self.call("/api/step", method="POST")
        st = self.call("/api/state")[1]["state"]
        self.assertEqual(len(st["ring"][1]["frames"]), 1)
        self.assertEqual(st["ring"][1]["frames"][0]["fid"], "F1")
        self.assertEqual(st["ring"][1]["frames"][0]["remaining"], 2)
        self.call("/api/step", method="POST")
        self.call("/api/step", method="POST")
        st = self.call("/api/state")[1]["state"]
        self.assertTrue(
            any(f["fid"] == "F1" and f["status"] == "delivered"
                for f in st["ledger"]))

    def test_backpressure_visible_in_api(self):
        self.call("/api/reset", {"capacity": 2})
        self.call("/api/inject/ring", {"fid": "B1", "hops": 8, "queue": 1})
        self.call("/api/inject/ring", {"fid": "B2", "hops": 8, "queue": 1})
        self.call("/api/inject/ring", {"fid": "A1", "hops": 8, "queue": 0})
        self.call("/api/step", method="POST")
        st = self.call("/api/state")[1]["state"]
        # A1 当 tick 被挡，日志里有 PFC 记录
        self.assertTrue(any(e["kind"] == "pfc" for e in st["log"]))
        self.assertEqual(
            next(f for f in st["ledger"] if f["fid"] == "A1")["queue"], 0)

    def test_deadlock_drop_and_recovery(self):
        _, data = self.call("/api/preset", method="POST")
        st = data["state"]
        self.assertEqual(st["phase"], "DEADLOCKED")
        self.assertTrue(st["can_drop"])
        _, data = self.call("/api/drop", {"queue": 0})
        st = data["state"]
        self.assertEqual(st["phase"], "RECOVERING")
        self.assertEqual(
            sum(1 for f in st["ledger"] if f["status"] == "dropped"), 1)
        code, data = self.call("/api/drop", {"queue": 1})
        self.assertEqual(code, 400)
        # 恢复期环内新帧退回、环外照常
        _, data = self.call("/api/inject/ring",
                            {"fid": "N1", "hops": 2, "queue": 0})
        self.assertFalse(data["result"]["accepted"])
        _, data = self.call("/api/inject/external", {"fid": "X1"})
        self.assertTrue(data["result"]["accepted"])

    def test_unlock_while_injecting_over_http(self):
        self.call("/api/preset", method="POST")
        self.call("/api/drop", {"queue": 0})
        n = accepted = rejected = 0
        guard = 0
        while guard < 100:
            guard += 1
            for qi in range(3):
                n += 1
                _, data = self.call(
                    "/api/inject/ring",
                    {"fid": f"W{n}", "hops": 3, "queue": qi})
                if data["result"]["accepted"]:
                    accepted += 1
                else:
                    rejected += 1
            self.call("/api/step", method="POST")
            if self.call("/api/state")[1]["state"]["phase"] == "NORMAL":
                break
        st = self.call("/api/state")[1]["state"]
        self.assertEqual(st["phase"], "NORMAL")
        self.assertEqual(accepted, 0)
        self.assertGreater(rejected, 0)
        pre = [f for f in st["ledger"] if f["fid"].startswith("A")]
        self.assertEqual(
            sum(1 for f in pre if f["status"] == "delivered"), 8)
        self.assertEqual(
            sum(1 for f in pre if f["status"] == "dropped"), 1)
        _, data = self.call("/api/inject/ring",
                            {"fid": "OK1", "hops": 2, "queue": 0})
        self.assertTrue(data["result"]["accepted"])

    def test_external_unaffected_throughout(self):
        self.call("/api/preset", method="POST")
        _, data = self.call("/api/inject/external", {"fid": "X1"})
        self.assertTrue(data["result"]["accepted"])
        self.call("/api/step", method="POST")
        st = self.call("/api/state")[1]["state"]
        self.assertEqual(
            next(f for f in st["ledger"] if f["fid"] == "X1")["status"],
            "delivered")

    def test_param_validation(self):
        code, data = self.call("/api/inject/ring",
                               {"fid": "Z", "hops": 0, "queue": 0})
        self.assertEqual(code, 400)
        self.assertFalse(data["ok"])
        code, _ = self.call("/api/drop", {"queue": 9})
        self.assertEqual(code, 400)
        code, _ = self.call("/api/nonexistent")
        self.assertEqual(code, 404)
        # 重复编号被拒
        self.call("/api/reset", {"capacity": 2})
        self.call("/api/inject/ring", {"fid": "DUP", "hops": 2, "queue": 0})
        code, _ = self.call("/api/inject/ring",
                            {"fid": "DUP", "hops": 2, "queue": 1})
        self.assertEqual(code, 400)
        # 非法出口模式被拒且返回 JSON 错误
        code, data = self.call("/api/reset", {"capacity": 3, "egress_mode": "bond"})
        self.assertEqual(code, 400)
        self.assertFalse(data["ok"])

    def test_shared_mode_contention_over_http(self):
        # 一键载入“Q0 环网 vs QX 保活”共享出口争用样例
        _, data = self.call("/api/demo/contention", {})
        st = data["state"]
        self.assertTrue(data["ok"])
        self.assertEqual(st["egress_mode"], "shared")
        self.assertEqual(st["capacity"], 10)
        self.assertEqual(len(st["ring"][0]["frames"]), 6)
        self.assertEqual(len(st["external"]["frames"]), 6)
        # 连推 12 拍：12 帧全部发出；逐拍记录满足每拍≤1 与公平上界
        sources = []
        for _ in range(12):
            _, data = self.call("/api/step", method="POST")
            st = data["state"]
            rec = st["egress_trace"][-1]
            self.assertLessEqual(len(rec["sent"]), 1)
            if rec["sent"]:
                sources.append(rec["sent"][0]["name"])
            q0, qx = rec["q0"], rec["qx"]
            if q0["state"] == "wait_egress":
                self.assertLessEqual(q0["waited"], 2)
            if qx["state"] == "wait_egress":
                self.assertLessEqual(qx["waited"], 1)
        self.assertEqual(sources[:6], ["QX", "QX", "Q0", "QX", "QX", "Q0"])
        self.assertEqual(st["egress_stats"]["0"]["sent"], 6)
        self.assertEqual(st["egress_stats"]["3"]["sent"], 6)
        delivered = {f["fid"]: f["status"] for f in st["ledger"]}
        self.assertTrue(all(delivered[f"R{i}"] == "delivered" for i in range(1, 7)))
        self.assertTrue(all(delivered[f"K{i}"] == "delivered" for i in range(1, 7)))
        # 页面 HTML 含共享出口面板与模式选择
        resp = self.client.get("/")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("共享出口逐拍记录".encode(), resp.data)
        self.assertIn("egress-mode".encode(), resp.data)

    def test_shared_preset_drop_drain_under_qx_flood_over_http(self):
        _, data = self.call("/api/preset", {"egress_mode": "shared"})
        st = data["state"]
        self.assertEqual(st["egress_mode"], "shared")
        self.assertEqual(st["phase"], "DEADLOCKED")
        # 死锁拍：Q0 队首在逐拍记录里是等下游空位
        self.call("/api/inject/external", {"fid": "Kd"})
        _, data = self.call("/api/step", method="POST")
        rec = data["state"]["egress_trace"][-1]
        self.assertEqual(rec["q0"]["state"], "wait_downstream")
        self.assertEqual(rec["qx"]["state"], "sent")
        # 丢 Q0 队首解锁
        _, data = self.call("/api/drop", {"queue": 0})
        self.assertEqual(data["state"]["phase"], "RECOVERING")
        n = 0
        guard = 0
        while guard < 200:
            guard += 1
            n += 1
            self.call("/api/inject/external", {"fid": f"KS{n}"})
            self.call("/api/step", method="POST")
            st = self.call("/api/state")[1]["state"]
            if st["phase"] == "NORMAL":
                break
        self.assertEqual(st["phase"], "NORMAL")
        # 存量 8 帧交付、A1 丢弃；逐拍记录全程无违规
        pre = [f for f in st["ledger"] if f["fid"].startswith("A")]
        self.assertEqual(sum(1 for f in pre if f["status"] == "delivered"), 8)
        self.assertEqual(sum(1 for f in pre if f["status"] == "dropped"), 1)
        for r in st["egress_trace"]:
            self.assertLessEqual(len(r["sent"]), 1)
            if r["q0"]["state"] == "wait_egress":
                self.assertLessEqual(r["q0"]["waited"], 2)
            if r["qx"]["state"] == "wait_egress":
                self.assertLessEqual(r["qx"]["waited"], 1)


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_real_gunicorn():
    """冒烟：真实 gunicorn TCP 服务只做短连接的关键路径探测。"""
    port = _free_port()
    base = f"http://127.0.0.1:{port}"
    proc = subprocess.Popen(
        [sys.executable, "-m", "gunicorn", "--bind", f"127.0.0.1:{port}",
         "--workers", "1", "--threads", "4", "app.web:app"],
        cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        preexec_fn=os.setsid if hasattr(os, "setsid") else None)
    try:
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                req = urllib.request.Request(
                    base + "/api/state", headers={"Connection": "close"})
                with urllib.request.urlopen(req, timeout=3) as resp:
                    if resp.status == 200:
                        break
            except (urllib.error.URLError, ConnectionError):
                time.sleep(0.4)
        else:
            raise AssertionError("gunicorn 未在超时内就绪")

        def post(path, payload):
            req = urllib.request.Request(
                base + path,
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json",
                         "Connection": "close"},
                method="POST")
            with urllib.request.urlopen(req, timeout=5) as resp:
                return json.loads(resp.read().decode())

        post("/api/preset", {})
        st = post("/api/drop", {"queue": 2})["state"]
        assert st["phase"] == "RECOVERING"
        r = post("/api/inject/ring",
                 {"fid": "H1", "hops": 2, "queue": 0})["result"]
        assert r["accepted"] is False  # 恢复期退回
        r = post("/api/inject/external", {"fid": "HX1"})["result"]
        assert r["accepted"] is True

        # 共享出口模式：争用样例 + 单步，逐拍记录每拍至多一发
        cd = post("/api/demo/contention", {})
        assert cd["ok"] and cd["state"]["egress_mode"] == "shared"
        st = post("/api/step", {})["state"]
        rec = st["egress_trace"][-1]
        assert len(rec["sent"]) == 1
        assert rec["sent"][0]["name"] in ("Q0", "QX")
        page = urllib.request.urlopen(
            urllib.request.Request(base + "/", headers={"Connection": "close"}),
            timeout=5).read().decode()
        assert "共享出口逐拍记录" in page
    finally:
        try:
            if hasattr(os, "killpg"):
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            else:
                proc.terminate()
            proc.wait(timeout=5)
        except (ProcessLookupError, subprocess.TimeoutExpired,
                PermissionError, OSError):
            pass


if __name__ == "__main__":
    # 先跑 unittest 套件，再做真实 gunicorn 探测
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromTestCase(SmokeTest)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful():
        sys.exit(1)
    print("\n-- 真实 gunicorn TCP 探测 --")
    test_real_gunicorn()
    print("真实 gunicorn 探测通过 ✔")
    print("\n全部 HTTP/WSGI 冒烟断言通过 ✔")
