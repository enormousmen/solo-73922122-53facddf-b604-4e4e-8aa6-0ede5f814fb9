# -*- coding: utf-8 -*-
"""共享物理出口（Q0 环网业务 ↔ QX 保活帧争用）测试。

全部基于标准库：

    python3 -I -m unittest discover -s tests -v

覆盖需求中的关键约定：
1. 开局可选 egress_mode：independent（原规则）/ shared（共享出口）；
2. 共享模式 Q0 与 QX 每拍合计至多发一帧，按拍初状态判定；
3. Q0 沿用原背压规则（最后一跳也占用出口），没发的队首能区分
   “等出口”与“等下游空位”；QX 有帧即可发；有可发队首出口不空转；
4. 公平上界：同一队首连续可发时 QX 最多空等 1 拍、Q0 最多 2 拍；
5. 三个环内队首都等下游空位才算 PFC 死锁（Q0 等出口不算）；
6. 丢一帧解锁后按实际交付扣减存量，持续往 QX 投帧也能排空全部存量；
7. 独立模式保持原行为：Q0/QX 同拍各可发一帧（既有 14 个测试之外的
   补充锚点）。
"""

import os
import random
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import (  # noqa: E402
    PfcEngine, EngineError, MODE_SHARED, MODE_INDEPENDENT,
    QX_MAX_EGRESS_WAIT, Q0_MAX_EGRESS_WAIT, EXT,
)


def scan_trace_invariants(eng):
    """对整段 egress_trace 做共享出口不变量检查，返回违规列表。"""
    bad = []
    for r in eng.egress_trace:
        if r["mode"] != MODE_SHARED:
            continue
        if len(r["sent"]) > 1:
            bad.append((r["tick"], "每拍发出超过 1 帧", len(r["sent"])))
        q0, qx = r["q0"], r["qx"]
        if q0["state"] == "wait_egress" and q0["waited"] > Q0_MAX_EGRESS_WAIT:
            bad.append((r["tick"], "Q0 空等超过 2 拍", q0))
        if qx["state"] == "wait_egress" and qx["waited"] > QX_MAX_EGRESS_WAIT:
            bad.append((r["tick"], "QX 空等超过 1 拍", qx))
        # 发出帧自带的实测等待也不得越界
        for s in r["sent"]:
            cap = QX_MAX_EGRESS_WAIT if s["queue"] == EXT else Q0_MAX_EGRESS_WAIT
            if s["wait"] > cap:
                bad.append((r["tick"], "发出帧等待越界", s))
        # 工作守恒：拍初有可发队首（sent/wait_egress 即拍初可发），本拍必发
        eligible = q0["state"] in ("sent", "wait_egress") or \
            qx["state"] in ("sent", "wait_egress")
        if eligible and not r["sent"]:
            bad.append((r["tick"], "有可发队首但出口空转"))
        # 队列容量永远不越界
    for qi, q in enumerate(eng.queues):
        if len(q) > eng.capacity:
            bad.append((-1, f"队列 {qi} 超容量", len(q)))
    return bad


class TestModeSelection(unittest.TestCase):
    def test_default_mode_is_independent(self):
        eng = PfcEngine(capacity=3)
        self.assertEqual(eng.egress_mode, MODE_INDEPENDENT)
        s = eng.snapshot()
        self.assertEqual(s["egress_mode"], MODE_INDEPENDENT)
        self.assertIn("egress_trace", s)
        self.assertIn("egress_stats", s)

    def test_bad_mode_rejected(self):
        with self.assertRaises(EngineError):
            PfcEngine(egress_mode="ethernet")
        eng = PfcEngine()
        with self.assertRaises(EngineError):
            eng.reset(egress_mode="shared-now")
        # 非法模式不改变当前模式
        self.assertEqual(eng.egress_mode, MODE_INDEPENDENT)
        eng.reset(egress_mode=MODE_SHARED)
        self.assertEqual(eng.egress_mode, MODE_SHARED)

    def test_preset_can_switch_mode(self):
        eng = PfcEngine(capacity=3)
        s = eng.preset_deadlock(egress_mode=MODE_SHARED)
        self.assertEqual(s["egress_mode"], MODE_SHARED)
        self.assertEqual(s["phase"], "DEADLOCKED")


class TestSharedContentionArbitration(unittest.TestCase):
    def setUp(self):
        # 容量 10：Q0 放 6 个 1 跳帧（在 Q0 即最后一跳，拍初始终可发，
        # 且最后一跳也占用共享出口），QX 放 6 个保活帧。
        self.eng = PfcEngine(capacity=10, egress_mode=MODE_SHARED)
        for i in range(1, 7):
            self.assertTrue(self.eng.inject_ring(f"R{i}", hops=1, qi=0)["accepted"])
        for i in range(1, 7):
            self.assertTrue(self.eng.inject_external(f"K{i}")["accepted"])

    def test_first_six_ticks_rhythm_and_bounds(self):
        for _ in range(6):
            self.eng.step()
        names = [r["sent"][0]["name"] for r in self.eng.egress_trace]
        # 常规保活优先 + Q0 两拍饥饿保护 => QX,QX,Q0 循环
        self.assertEqual(names, ["QX", "QX", "Q0", "QX", "QX", "Q0"])
        bad = scan_trace_invariants(self.eng)
        self.assertEqual(bad, [])
        # 具体等待拍数：被强制的 Q0 队首 R1/R2 均空等 2 拍；
        # QX 在 Q0 强制拍之后的队首 K3 空等 1 拍（K5 在第 7 拍后才发出，
        # 放到 12 拍排空用例里核对）。
        waits = {s["fid"]: s["wait"]
                 for r in self.eng.egress_trace for s in r["sent"]}
        self.assertEqual(waits["R1"], 2)
        self.assertEqual(waits["R2"], 2)
        self.assertEqual(waits["K3"], 1)
        self.assertLessEqual(max(w for f, w in waits.items() if f.startswith("R")), 2)
        self.assertLessEqual(max(w for f, w in waits.items() if f.startswith("K")), 1)

    def test_drain_both_queues_all_delivered(self):
        for _ in range(12):
            self.eng.step()
        bad = scan_trace_invariants(self.eng)
        self.assertEqual(bad, [])
        r_delivered = [f for f in self.eng.frames.values()
                       if f.fid.startswith("R") and f.status == "delivered"]
        k_delivered = [f for f in self.eng.frames.values()
                       if f.fid.startswith("K") and f.status == "delivered"]
        self.assertEqual(len(r_delivered), 6)
        self.assertEqual(len(k_delivered), 6)
        self.assertEqual(self.eng.queues[0], [])
        self.assertEqual(self.eng.queues[EXT], [])
        # 12 拍完整节奏下每帧实测空等：R1/R2/R3=2，K3/K5=1，其余 0
        waits = {s["fid"]: s["wait"]
                 for r in self.eng.egress_trace for s in r["sent"]}
        for fid in ("R1", "R2", "R3"):
            self.assertEqual(waits[fid], Q0_MAX_EGRESS_WAIT, fid)
        for fid in ("K3", "K5"):
            self.assertEqual(waits[fid], QX_MAX_EGRESS_WAIT, fid)
        # 统计字段可用（引擎内部按整数队列下标建键）
        stats = self.eng.egress_stats
        self.assertEqual(stats[0]["sent"], 6)
        self.assertEqual(stats[EXT]["sent"], 6)
        self.assertEqual(stats[0]["wait_max"], Q0_MAX_EGRESS_WAIT)
        self.assertEqual(stats[EXT]["wait_max"], QX_MAX_EGRESS_WAIT)
        # 快照里的统计键为字符串，供 JSON/前端使用
        snap_stats = self.eng.snapshot()["egress_stats"]
        self.assertEqual(snap_stats["0"]["sent"], 6)
        self.assertEqual(snap_stats["3"]["sent"], 6)

    def test_work_conserving_when_only_one_eligible(self):
        eng = PfcEngine(capacity=5, egress_mode=MODE_SHARED)
        eng.inject_external("K1")
        eng.step()  # Q0 空：只有 QX 可发
        rec = eng.egress_trace[-1]
        self.assertEqual(rec["sent"][0]["name"], "QX")
        self.assertEqual(rec["qx"]["state"], "sent")
        self.assertEqual(rec["q0"]["state"], "empty")
        # QX 空、Q0 有 1 跳帧：只有 Q0 可发，出口同样不空转
        eng.inject_ring("R1", hops=1, qi=0)
        eng.step()
        rec = eng.egress_trace[-1]
        self.assertEqual(rec["sent"][0]["name"], "Q0")
        self.assertEqual(rec["q0"]["state"], "sent")
        self.assertEqual(rec["qx"]["state"], "empty")


class TestSharedBackpressureDistinction(unittest.TestCase):
    def test_q0_blocked_downstream_is_not_egress_wait(self):
        eng = PfcEngine(capacity=2, egress_mode=MODE_SHARED)
        # 填满 Q1；Q0 队首是多跳帧 => 拍初即等下游空位
        eng.inject_ring("B1", hops=8, qi=1)
        eng.inject_ring("B2", hops=8, qi=1)
        eng.inject_ring("A1", hops=8, qi=0)
        eng.inject_external("K1")
        eng.step()
        rec = eng.egress_trace[-1]
        # Q0 没发，原因是等下游空位，而不是等出口
        self.assertEqual(rec["q0"]["state"], "wait_downstream")
        self.assertEqual(rec["q0"]["fid"], "A1")
        self.assertIn("下游空位", rec["q0"]["reason"])
        # 本拍唯一可发的 QX 获发
        self.assertEqual([(s["name"], s["fid"]) for s in rec["sent"]],
                         [("QX", "K1")])
        self.assertEqual(rec["qx"]["state"], "sent")
        # A1 仍在 Q0 队首，PFC 日志在册
        self.assertEqual(eng.queues[0][0].fid, "A1")
        self.assertTrue(any(e["kind"] == "pfc" and "A1" in e["message"]
                            for e in eng.log))
        # 上一拍 Q1 队首 B1 已搬去 Q2，Q1 出现空位；下一拍 A1 即可发，
        # 此时 QX 已空，Q0 独享出口、动作是转发 Q1。
        eng.step()
        rec2 = eng.egress_trace[-1]
        self.assertEqual(rec2["q0"]["state"], "sent")
        self.assertEqual(rec2["q0"]["action"], "forward")
        self.assertEqual(rec2["sent"][0]["name"], "Q0")
        self.assertEqual(eng.frames["A1"].queue, 1)


class TestSharedDeadlockAndDrain(unittest.TestCase):
    def test_deadlock_requires_three_downstream_waits(self):
        eng = PfcEngine(capacity=3, egress_mode=MODE_SHARED)
        s = eng.preset_deadlock()
        self.assertEqual(s["phase"], "DEADLOCKED")
        self.assertTrue(s["can_drop"])
        for q in s["ring"]:
            self.assertTrue(q["head_blocked"])
        # 死锁拍：Q0 队首在记录里是 wait_downstream，不是 wait_egress；
        # QX 有帧时每拍由 QX 独享出口发出。
        eng.inject_external("Kd1")
        eng.step()
        rec = eng.egress_trace[-1]
        self.assertEqual(rec["q0"]["state"], "wait_downstream")
        self.assertEqual(rec["qx"]["state"], "sent")
        self.assertEqual(len(rec["sent"]), 1)
        # 死锁态环上完全冻结
        before = {f.fid: (f.queue, f.remaining)
                  for f in eng.frames.values() if f.status == "queued"
                  and f.hops > 0}
        eng.step()
        after = {f.fid: (f.queue, f.remaining)
                 for f in eng.frames.values() if f.status == "queued"
                 and f.hops > 0}
        self.assertEqual(before, after)

    def test_unlock_drains_stock_under_continuous_qx_flood(self):
        """核心场景：共享出口 + 死锁丢一帧 + 持续猛投 QX，存量仍须排空。"""
        eng = PfcEngine(capacity=3, egress_mode=MODE_SHARED)
        eng.preset_deadlock()  # 9 个解锁前存量帧 A1..A9
        pre = set(eng._pre_unlock)
        self.assertEqual(len(pre), 9)
        eng.drop_head(0)       # 丢 Q0 队首 A1 => 8 帧待排空
        self.assertEqual(eng.phase, "RECOVERING")

        qx_attempts = qx_accepted = ring_accepted = 0
        guard = 0
        while eng.phase != "NORMAL" and guard < 200:
            guard += 1
            # 每拍持续向 QX 投保活帧（队列满会被退回，也算“持续投”）
            qx_attempts += 1
            r = eng.inject_external(f"K{qx_attempts}")
            qx_accepted += int(r["accepted"])
            # 同时每拍尝试投环内新帧：恢复期必须全部退回、无一插队
            rr = eng.inject_ring(f"N{guard}", hops=3, qi=guard % 3)
            ring_accepted += int(rr["accepted"])
            eng.step()

        self.assertLess(guard, 200, "恢复期未能在 200 拍内排空")
        self.assertEqual(eng.phase, "NORMAL")
        self.assertEqual(ring_accepted, 0, "恢复期环内新帧不得插队")
        self.assertGreater(qx_accepted, 0)
        # 按实际交付扣减存量：8 帧交付、1 帧丢弃，无遗留
        delivered = [fid for fid in pre if eng.frames[fid].status == "delivered"]
        dropped = [fid for fid in pre if eng.frames[fid].status == "dropped"]
        unfinished = [fid for fid in pre
                      if eng.frames[fid].status not in ("delivered", "dropped")]
        self.assertEqual(len(delivered), 8)
        self.assertEqual(dropped, ["A1"])
        self.assertEqual(unfinished, [])
        # 全程共享出口不变量（含公平上界、每拍至多一帧、工作守恒）
        self.assertEqual(scan_trace_invariants(eng), [])
        # 把 QX 残余也排空，所有已收下的保活帧都应交付
        g = 0
        while eng.queues[EXT] and g < 100:
            eng.step()
            g += 1
        self.assertEqual(eng.queues[EXT], [])
        k_delivered = sum(1 for f in eng.frames.values()
                          if f.fid.startswith("K") and f.status == "delivered")
        self.assertEqual(k_delivered, qx_accepted)
        # 恢复正常后环内可重新入队
        r = eng.inject_ring("OK1", hops=2, qi=0)
        self.assertTrue(r["accepted"])


class TestIndependentModeUnchanged(unittest.TestCase):
    def test_q0_and_qx_can_send_same_tick(self):
        eng = PfcEngine(capacity=5)  # 默认 independent
        self.assertEqual(eng.egress_mode, MODE_INDEPENDENT)
        eng.inject_ring("R1", hops=1, qi=0)
        eng.inject_external("K1")
        eng.step()
        rec = eng.egress_trace[-1]
        self.assertEqual(rec["mode"], MODE_INDEPENDENT)
        self.assertEqual(len(rec["sent"]), 2)
        self.assertEqual({s["name"] for s in rec["sent"]}, {"Q0", "QX"})
        self.assertEqual(eng.frames["R1"].status, "delivered")
        self.assertEqual(eng.frames["K1"].status, "delivered")
        # 独立模式没有争用等待
        self.assertEqual(rec["sent"][0]["wait"], 0)
        self.assertEqual(eng.egress_stats[0]["wait_max"], 0)
        self.assertEqual(eng.egress_stats[EXT]["wait_max"], 0)

    def test_independent_multi_hop_q0_forward_recorded(self):
        eng = PfcEngine(capacity=3)
        eng.inject_ring("R2", hops=3, qi=0)
        eng.step()  # Q0 -> Q1
        rec = eng.egress_trace[-1]
        self.assertEqual(rec["q0"]["state"], "sent")
        self.assertEqual(rec["q0"]["action"], "forward")
        self.assertEqual(rec["sent"][0]["action"], "forward")
        self.assertEqual(eng.frames["R2"].queue, 1)


class TestContentionScenarioLoaderAndSoak(unittest.TestCase):
    def test_loader_builds_shared_contention(self):
        eng = PfcEngine()
        s = eng.load_contention_scenario()
        self.assertEqual(s["egress_mode"], MODE_SHARED)
        self.assertEqual(s["tick"], 0)
        self.assertEqual(len(s["ring"][0]["frames"]), 6)
        self.assertEqual(len(s["external"]["frames"]), 6)
        self.assertEqual(eng.egress_trace, [])
        for _ in range(12):
            eng.step()
        self.assertEqual(scan_trace_invariants(eng), [])
        self.assertEqual(
            sum(1 for f in eng.frames.values() if f.status == "delivered"), 12)

    def test_randomized_soak_never_violates_bounds(self):
        rnd = random.Random(20261202)
        eng = PfcEngine(capacity=6, egress_mode=MODE_SHARED)
        q0_seq = qx_seq = 0
        for _ in range(400):
            # 持续补充 Q0 的 1 跳可发帧与随机 QX 保活帧（满了就退回）
            q0_seq += 1
            eng.inject_ring(f"Q{q0_seq:03d}", hops=1, qi=0)
            if rnd.random() < 0.7:
                qx_seq += 1
                eng.inject_external(f"X{qx_seq:03d}")
            eng.step()
            bad = scan_trace_invariants(eng)
            self.assertEqual(bad, [], msg=f"tick {eng.tick}: {bad[:3]}")
        # 长时间运行后引擎仍自洽：所有在队帧编号与队列一致
        for qi, q in enumerate(eng.queues):
            self.assertLessEqual(len(q), eng.capacity)
            for f in q:
                self.assertIs(eng.frames[f.fid], f)


if __name__ == "__main__":
    unittest.main(verbosity=2)
