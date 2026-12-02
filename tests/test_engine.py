# -*- coding: utf-8 -*-
"""PfcEngine 单元/场景测试，全部基于标准库：

    python -I -m unittest discover -s tests -v

其中 test_unlock_while_injecting 即“边解锁边投帧”演练：
恢复期不断投环内新帧，验证存量帧仍被逐帧送完、新帧全部退回，
送完后新帧恢复正常入队。
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import (  # noqa: E402
    PfcEngine, EngineError, NORMAL, DEADLOCKED, RECOVERING, NEXT,
)


class TestBasicForwarding(unittest.TestCase):
    def test_last_hop_delivered_directly(self):
        eng = PfcEngine(capacity=3)
        eng.inject_ring("F1", hops=1, qi=0)
        s = eng.step()
        self.assertEqual(s["tick"], 1)
        self.assertEqual(eng.frames["F1"].status, "delivered")
        self.assertEqual(s["phase"], NORMAL)

    def test_multi_hop_waits_for_space(self):
        eng = PfcEngine(capacity=2)
        eng.inject_ring("F1", hops=3, qi=0)
        # tick1: Q0 -> Q1（下游有空位）
        eng.step()
        self.assertEqual(eng.frames["F1"].queue, 1)
        self.assertEqual(eng.frames["F1"].remaining, 2)
        # tick2: Q1 -> Q2
        eng.step()
        self.assertEqual(eng.frames["F1"].queue, 2)
        self.assertEqual(eng.frames["F1"].remaining, 1)
        # tick3: 最后一跳直接交付
        eng.step()
        self.assertEqual(eng.frames["F1"].status, "delivered")

    def test_backpressure_holds_fifo(self):
        eng = PfcEngine(capacity=2)
        # 跳数取大一些，保证验证窗口内没有帧进入“最后一跳直接交付”
        H = 8
        # 把 Q1 填满，Q0 队首需要进入 Q1（非最后一跳）=> 当 tick 被背压
        eng.inject_ring("B1", hops=H, qi=1)
        eng.inject_ring("B2", hops=H, qi=1)
        eng.inject_ring("A1", hops=H, qi=0)
        eng.step()
        # A1 基于快照判定下游满，本 tick 留在原队，日志记录 PFC 暂停
        self.assertEqual(eng.frames["A1"].queue, 0)
        self.assertTrue(any(e["kind"] == "pfc" and "A1" in e["message"]
                            for e in eng.log))
        # 再造持续背压：step1 后 Q1=[B2]、Q2=[B1] 各有空位，
        # 重新填满三个队列，使下一 tick 三队首同时被挡（构成死锁）
        eng.inject_ring("B3", hops=H, qi=1)   # Q1 -> [B2, B3]
        eng.inject_ring("C1", hops=H, qi=2)   # Q2 -> [B1, C1]
        # 第二帧不得越过队首（FIFO）
        eng.inject_ring("A2", hops=H, qi=0)   # Q0 -> [A1, A2]
        self.assertEqual([f.fid for f in eng.queues[0]], ["A1", "A2"])
        s = eng.step()
        self.assertTrue(s["ring"][0]["head_blocked"])
        self.assertEqual([f.fid for f in eng.queues[0]], ["A1", "A2"])
        self.assertEqual(s["phase"], "DEADLOCKED")


class TestDeadlock(unittest.TestCase):
    def test_preset_deadlock_detected(self):
        eng = PfcEngine(capacity=3)
        s = eng.preset_deadlock()
        self.assertEqual(s["phase"], DEADLOCKED)
        self.assertTrue(s["can_drop"])
        for q in s["ring"]:
            self.assertEqual(len(q["frames"]), 3)
            self.assertTrue(q["head_blocked"])

    def test_step_under_deadlock_moves_nothing_on_ring(self):
        eng = PfcEngine(capacity=2)
        eng.preset_deadlock()
        before = {f.fid: (f.queue, f.remaining)
                  for f in eng.frames.values() if f.status == "queued"}
        eng.step()
        eng.step()
        after = {f.fid: (f.queue, f.remaining)
                 for f in eng.frames.values() if f.status == "queued"}
        self.assertEqual(before, after)  # 环上完全冻结
        self.assertEqual(eng.phase, DEADLOCKED)

    def test_drop_only_allowed_under_full_wait(self):
        eng = PfcEngine(capacity=2)
        eng.inject_ring("F1", hops=2, qi=0)
        with self.assertRaises(EngineError):
            eng.drop_head(0)
        eng.preset_deadlock()
        with self.assertRaises(EngineError):
            eng.drop_head(3)  # 非法队列
        s = eng.drop_head(1)
        self.assertEqual(s["phase"], RECOVERING)
        self.assertEqual(eng.frames[[
            f.fid for f in eng.frames.values() if f.status == "dropped"
        ][0]].status, "dropped")
        # 恢复期不再允许丢帧
        with self.assertRaises(EngineError):
            eng.drop_head(0)

    def test_drop_creates_single_hole_and_drains(self):
        eng = PfcEngine(capacity=2)
        eng.preset_deadlock()  # 6 帧，hops=4
        eng.drop_head(0)
        queued = [f for f in eng.frames.values() if f.status == "queued"]
        self.assertEqual(len(queued), 5)
        # 持续推进直到全部存量帧送完
        guard = 0
        while eng.phase == RECOVERING and guard < 100:
            eng.step()
            guard += 1
        self.assertLess(guard, 100)
        self.assertEqual(eng.phase, NORMAL)
        # 5 帧全部交付，1 帧丢弃
        self.assertEqual(
            sum(1 for f in eng.frames.values() if f.status == "delivered"), 5)
        self.assertEqual(
            sum(1 for f in eng.frames.values() if f.status == "dropped"), 1)


class TestRecoveryInjection(unittest.TestCase):
    def test_ring_new_frames_rejected_during_recovery(self):
        eng = PfcEngine(capacity=2)
        eng.preset_deadlock()
        eng.drop_head(0)
        r = eng.inject_ring("N1", hops=2, qi=0)
        self.assertFalse(r["accepted"])
        self.assertEqual(eng.frames["N1"].status, "rejected")
        # 退回的帧编号之后可重新投递
        eng.step()
        r2 = eng.inject_ring("N1", hops=2, qi=0)
        # 恢复期内仍拒收
        self.assertFalse(r2["accepted"])

    def test_unlock_while_injecting(self):
        """核心演练：边解锁边持续投新帧。"""
        eng = PfcEngine(capacity=3)
        eng.preset_deadlock()  # 9 存量帧，hops=5
        eng.drop_head(0)       # 丢 1 帧 => 8 帧待排空
        pre = set(eng._pre_unlock)
        self.assertEqual(len(pre), 8)

        rejected_new, accepted_new = [], []
        n = 0
        guard = 0
        # 每个 tick 都向环内三个队列轮流尝试投新帧，同时推进转发
        while guard < 200:
            guard += 1
            for qi in range(3):
                n += 1
                fid = f"N{n}"
                r = eng.inject_ring(fid, hops=3, qi=qi)
                (accepted_new if r["accepted"] else rejected_new).append(fid)
            eng.step()
            if eng.phase == NORMAL:
                break

        self.assertEqual(eng.phase, NORMAL)
        # 恢复期内所有新帧必须全部退回，无一插队
        self.assertEqual(accepted_new, [])
        self.assertTrue(len(rejected_new) > 0)
        # 解锁前收下的 8 帧全部交付，无一被再丢
        for fid in pre:
            self.assertEqual(eng.frames[fid].status, "delivered",
                             f"存量帧 {fid} 未交付")
        # 回到正常态后，环内新帧恢复入队
        r = eng.inject_ring("OK1", hops=2, qi=0)
        self.assertTrue(r["accepted"])
        self.assertEqual(eng.frames["OK1"].status, "queued")

    def test_external_unaffected_throughout(self):
        eng = PfcEngine(capacity=2)
        eng.preset_deadlock()
        # 死锁期环外照常入队、每 tick 照常交付
        self.assertTrue(eng.inject_external("X1")["accepted"])
        eng.step()
        self.assertEqual(eng.frames["X1"].status, "delivered")
        eng.drop_head(0)
        self.assertTrue(eng.inject_external("X2")["accepted"])
        eng.step()
        self.assertEqual(eng.frames["X2"].status, "delivered")
        # 环外队列满时也有背压退回，但与环状态无关
        eng2 = PfcEngine(capacity=1)
        eng2.inject_external("Y1")
        r = eng2.inject_external("Y2")
        self.assertFalse(r["accepted"])


class TestFifoAndSimultaneous(unittest.TestCase):
    def test_simultaneous_step_no_intra_tick_chain(self):
        """同一 tick 内不允许连锁搬移：搬移基于快照，每帧每 tick 最多走一跳。"""
        eng = PfcEngine(capacity=3)
        eng.inject_ring("F1", hops=4, qi=0)
        eng.step()
        self.assertEqual(eng.frames["F1"].queue, 1)  # 只前进一跳
        eng.step()
        self.assertEqual(eng.frames["F1"].queue, 2)

    def test_fifo_order_preserved_through_ring(self):
        eng = PfcEngine(capacity=4)
        for i in range(3):
            eng.inject_ring(f"P{i}", hops=2, qi=0)
        order = []
        guard = 0
        while guard < 50:
            guard += 1
            before = {f.fid for f in eng.frames.values()
                      if f.status == "delivered"}
            eng.step()
            after = {f.fid for f in eng.frames.values()
                     if f.status == "delivered"}
            for fid in sorted(after - before):
                order.append(fid)
            if len(order) == 3:
                break
        self.assertEqual(order, ["P0", "P1", "P2"])

    def test_duplicate_fid_rejected(self):
        eng = PfcEngine(capacity=2)
        eng.inject_ring("DUP", hops=2, qi=0)
        with self.assertRaises(EngineError):
            eng.inject_ring("DUP", hops=2, qi=1)

    def test_reset_clears_everything(self):
        eng = PfcEngine(capacity=2)
        eng.preset_deadlock()
        s = eng.reset(capacity=4)
        self.assertEqual(s["capacity"], 4)
        self.assertEqual(s["phase"], NORMAL)
        self.assertEqual(s["ledger"], [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
