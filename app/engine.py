# -*- coding: utf-8 -*-
"""PFC（基于优先级的流控）环网死锁演练核心引擎。

拓扑：三个等容量 FIFO 队列 Q0 -> Q1 -> Q2 -> Q0 连成环，
另有一个环外队列 QX 独立收发。

规则（对应演练需求）：
1. 环内帧每经过一个队列记一跳；最后一跳直接交付，
   其余各跳必须等下一个队列出现空位才能搬移（背压/PFC 暂停）。
2. 每个 tick 三个队列按同一份快照同时推进，保证 FIFO 语义。
3. 仅当三个队首都在等待下一队列空位（环死锁）时，
   才允许任选一队丢弃队首，且一次 tick 只丢一帧。
4. 死锁解除后进入恢复期：解锁前已收下的环内帧必须全部送完，
   期间环内新帧一律退回（retry），环外队列照常收发。
5. 恢复完成后回到正常态，环内恢复正常入队。

引擎本身只依赖标准库，方便用 ``python -I`` 离线测试。
"""

from __future__ import annotations

from dataclasses import dataclass, field, asdict
from typing import Any

NORMAL = "NORMAL"          # 正常态：环内可入队、可转发
DEADLOCKED = "DEADLOCKED"  # 死锁态：三个队首都被背压，等待丢帧
RECOVERING = "RECOVERING"  # 恢复期：排空解锁前的存量帧，拒收环内新帧

RING_SIZE = 3
EXT = RING_SIZE            # 环外队列下标
NEXT = [1, 2, 0]           # 环内下游：Q0->Q1, Q1->Q2, Q2->Q0
RING_NAMES = ["Q0", "Q1", "Q2"]
EXT_NAME = "QX"


class EngineError(ValueError):
    """参数非法或当前状态不允许该操作。"""


@dataclass
class Frame:
    """一帧数据。

    fid          编号（用户指定的数字/字符串，页面上即帧编号）
    hops         入队时设定的环内跳数（环外帧为 0）
    remaining    剩余跳数；==1 时下一 tick 直接交付
    queue        当前所在队列下标，已交付为 -1
    accepted_at  进入环网的 tick（死锁解锁前的帧据此识别）
    status       queued / delivered / dropped / rejected
    note         去向备注
    """

    fid: str
    hops: int
    remaining: int
    queue: int
    accepted_at: int
    status: str = "queued"
    note: str = ""

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["fid"] = str(self.fid)
        return d


class PfcEngine:
    def __init__(self, capacity: int = 3) -> None:
        if not isinstance(capacity, int) or capacity < 1:
            raise EngineError("队列容量必须为正整数")
        self.capacity = capacity
        self.phase: str = NORMAL
        self.tick: int = 0
        self.deadlock_at: int | None = None
        # 解锁前入环、且尚未交付/丢弃的帧编号集合，用于恢复期判定
        self._pre_unlock: set[str] = set()
        self.queues: list[list[Frame]] = [[] for _ in range(RING_SIZE + 1)]
        self.frames: dict[str, Frame] = {}
        self.log: list[dict[str, Any]] = []
        self._auto = 0

    # ------------------------------------------------------------------ #
    # 内部工具
    # ------------------------------------------------------------------ #
    def _emit(self, tick: int, kind: str, message: str, fids: list[str] | None = None) -> None:
        entry = {"tick": tick, "kind": kind, "message": message}
        if fids is not None:
            entry["fids"] = fids
        self.log.append(entry)
        # 日志只保留最近 300 条，避免长时间演练内存膨胀
        if len(self.log) > 300:
            del self.log[:-300]

    def _head_blocked(self, qi: int, ring: list[list[Frame]]) -> bool:
        """快照视角下，环内队列 qi 的队首是否在等下游空位。"""
        q = ring[qi]
        if not q:
            return False
        head = q[0]
        if head.remaining <= 1:
            return False  # 最后一跳直接交付，不占下游空位
        return len(ring[NEXT[qi]]) >= self.capacity

    def _is_ring_deadlocked(self, ring: list[list[Frame]]) -> bool:
        """三个队首都在等下一队列空位（队列全满且无人可交付）。"""
        return all(self._head_blocked(i, ring) for i in range(RING_SIZE))

    def _check_deadlock(self) -> None:
        if self.phase == NORMAL and self._is_ring_deadlocked(self.queues):
            self.phase = DEADLOCKED
            self.deadlock_at = self.tick
            self._pre_unlock = {
                f.fid for q in self.queues[:RING_SIZE] for f in q
            }
            self._emit(self.tick, "deadlock",
                       "三个队首均等待下游空位，环网死锁，PFC 暂停")

    # ------------------------------------------------------------------ #
    # 入队
    # ------------------------------------------------------------------ #
    def inject_ring(self, fid: Any, hops: int, qi: int) -> dict[str, Any]:
        """向环内队列 qi 投一帧，跳数 hops。"""
        fid = str(fid)
        if not fid:
            raise EngineError("帧编号不能为空")
        if fid in self.frames and self.frames[fid].status == "queued":
            raise EngineError(f"帧 {fid} 已在队列中，编号不可重复")
        if not isinstance(hops, int) or isinstance(hops, bool) or hops < 1:
            raise EngineError("环内帧跳数必须为 >=1 的整数")
        if not isinstance(qi, int) or qi not in range(RING_SIZE):
            raise EngineError(f"环内队列下标必须是 0..{RING_SIZE - 1}")

        # 恢复期 / 死锁期：环内新帧退回调用方重试，不占用缓冲
        if self.phase in (RECOVERING, DEADLOCKED):
            reason = ("恢复期拒收：先送完解锁前的存量帧" if self.phase == RECOVERING
                      else "死锁期拒收：环内缓冲全部占满")
            self._record_rejected(fid, hops, reason)
            self._emit(self.tick, "retry", f"环内新帧 {fid} 退回重试（{reason}）", [fid])
            return {"accepted": False, "reason": reason, "fid": fid}

        q = self.queues[qi]
        if len(q) >= self.capacity:
            reason = f"{RING_NAMES[qi]} 已满（PFC 背压），请稍后重试"
            self._record_rejected(fid, hops, reason)
            self._emit(self.tick, "retry", f"环内新帧 {fid} 退回重试（{reason}）", [fid])
            return {"accepted": False, "reason": reason, "fid": fid}

        frame = Frame(fid=fid, hops=hops, remaining=hops, queue=qi,
                      accepted_at=self.tick)
        q.append(frame)
        self.frames[fid] = frame
        self._emit(self.tick, "inject",
                   f"帧 {fid}（{hops} 跳）进入 {RING_NAMES[qi]}，剩余 {hops} 跳", [fid])
        self._check_deadlock()
        return {"accepted": True, "fid": fid}

    def inject_external(self, fid: Any) -> dict[str, Any]:
        """向环外队列 QX 投一帧；任何阶段都照常收发。"""
        fid = str(fid)
        if not fid:
            raise EngineError("帧编号不能为空")
        if fid in self.frames and self.frames[fid].status == "queued":
            raise EngineError(f"帧 {fid} 已在队列中，编号不可重复")

        q = self.queues[EXT]
        if len(q) >= self.capacity:
            reason = f"{EXT_NAME} 已满，请稍后重试"
            self._record_rejected(fid, 0, reason)
            self._emit(self.tick, "retry", f"环外新帧 {fid} 退回（{reason}）", [fid])
            return {"accepted": False, "reason": reason, "fid": fid}

        frame = Frame(fid=fid, hops=0, remaining=0, queue=EXT,
                      accepted_at=self.tick)
        q.append(frame)
        self.frames[fid] = frame
        self._emit(self.tick, "inject", f"环外帧 {fid} 进入 {EXT_NAME}", [fid])
        return {"accepted": True, "fid": fid}

    def _record_rejected(self, fid: str, hops: int, reason: str) -> None:
        # 退回的帧也登记到台账，状态 rejected，便于页面显示去向；
        # 同一编号退回后允许重新投递。
        self.frames[fid] = Frame(
            fid=fid, hops=hops, remaining=hops, queue=-1,
            accepted_at=self.tick, status="rejected", note=reason,
        )

    # ------------------------------------------------------------------ #
    # 单步推进
    # ------------------------------------------------------------------ #
    def step(self) -> dict[str, Any]:
        """推进一个 tick：环内按快照同时转发，环外队首直接交付。"""
        self.tick += 1
        tick = self.tick
        snapshot = [list(q) for q in self.queues]
        new_ring: list[list[Frame]] = [[] for _ in range(RING_SIZE)]
        moved: list[str] = []
        delivered: list[str] = []
        blocked: list[str] = []
        # 已离开原队列位置的帧对象（搬移或交付），重建原队列时据此跳过，
        # 不能用 status 判定：搬移帧在新队列里仍是 queued。
        displaced: set[int] = set()

        # 1) 先处理各环内队列队首（基于同一份快照判定，避免同 tick 串位）
        for qi in range(RING_SIZE):
            old_q = snapshot[qi]
            if not old_q:
                continue
            head = old_q[0]
            if head.remaining <= 1:
                # 最后一跳：直接交付
                head.remaining = 0
                head.queue = -1
                head.status = "delivered"
                head.note = f"tick {tick} 由 {RING_NAMES[qi]} 最后一跳交付"
                delivered.append(head.fid)
                displaced.add(id(head))
                self._pre_unlock.discard(head.fid)
            elif len(snapshot[NEXT[qi]]) < self.capacity:
                # 下游有空位：搬移到下游队尾，剩余跳数 -1
                head.remaining -= 1
                head.queue = NEXT[qi]
                new_ring[NEXT[qi]].append(head)
                moved.append(head.fid)
                displaced.add(id(head))
            else:
                # 背压：队首留队，整列 FIFO 等待
                blocked.append(head.fid)

        # 2) 未被处理的队首连同其余帧整体留在原队列（FIFO 保序），
        #    再把搬入帧追加到对应队尾。
        for qi in range(RING_SIZE):
            for f in snapshot[qi]:
                if id(f) not in displaced:
                    new_ring[qi].append(f)

        self.queues[:RING_SIZE] = new_ring

        if moved:
            self._emit(tick, "forward",
                       "转发 " + ", ".join(f"帧 {f}" for f in moved), moved)
        if delivered:
            self._emit(tick, "deliver",
                       "交付 " + ", ".join(f"帧 {f}" for f in delivered), delivered)
        if blocked:
            self._emit(tick, "pfc",
                       "PFC 暂停：" + ", ".join(
                           f"帧 {f} 等待下游空位" for f in blocked), blocked)

        # 3) 环外队列：每 tick 队首直接交付，不受环网状态影响
        ext = self.queues[EXT]
        if ext:
            f = ext.pop(0)
            f.queue = -1
            f.status = "delivered"
            f.note = f"tick {tick} 经 {EXT_NAME} 直接交付"
            delivered.append(f.fid)
            self._emit(tick, "deliver", f"环外帧 {f.fid} 照常交付", [f.fid])

        # 4) 阶段迁移
        if self.phase == NORMAL:
            self._check_deadlock()
        elif self.phase == DEADLOCKED:
            # 死锁态且仍未丢帧时，环上不会有任何搬移；
            # 若死锁条件消失（例如外部 reset 不应发生，这里做防御），
            # 直接进入恢复期。
            if not self._is_ring_deadlocked(self.queues):
                self.phase = RECOVERING
                self._emit(tick, "recover",
                           "死锁解除，进入恢复期：存量帧送完前拒收环内新帧")
        elif self.phase == RECOVERING:
            if not self._pre_unlock:
                self.phase = NORMAL
                self._emit(tick, "normal",
                           "解锁前存量帧已全部送完，恢复环内正常入队")

        return self.snapshot()

    # ------------------------------------------------------------------ #
    # 死锁丢帧
    # ------------------------------------------------------------------ #
    def drop_head(self, qi: int) -> dict[str, Any]:
        """死锁态下丢弃指定环内队列的队首（一次只允许丢一帧）。"""
        if not isinstance(qi, int) or qi not in range(RING_SIZE):
            raise EngineError(f"队列下标必须是 0..{RING_SIZE - 1}")
        if self.phase != DEADLOCKED:
            raise EngineError("仅在死锁态（三个队首都在等空位）才允许丢帧")
        if not self._is_ring_deadlocked(self.queues):
            raise EngineError("当前不满足三队首同时等待空位的丢帧条件")
        q = self.queues[qi]
        if not q:
            raise EngineError(f"{RING_NAMES[qi]} 为空，无队首可丢")

        victim = q.pop(0)
        victim.status = "dropped"
        victim.queue = -1
        victim.note = f"tick {self.tick} 死锁解除：从 {RING_NAMES[qi]} 丢队首"
        self._pre_unlock.discard(victim.fid)
        self.phase = RECOVERING
        self._emit(self.tick, "drop",
                   f"丢弃 {RING_NAMES[qi]} 队首帧 {victim.fid}（仅丢一帧），"
                   "腾出一个空位并进入恢复期", [victim.fid])
        return self.snapshot()

    # ------------------------------------------------------------------ #
    # 预置 / 重置
    # ------------------------------------------------------------------ #
    def reset(self, capacity: int | None = None) -> dict[str, Any]:
        """清空全部状态，可同时调整队列容量。"""
        if capacity is not None:
            if not isinstance(capacity, int) or capacity < 1:
                raise EngineError("队列容量必须为正整数")
            self.capacity = capacity
        self.phase = NORMAL
        self.tick = 0
        self.deadlock_at = None
        self._pre_unlock.clear()
        self.queues = [[] for _ in range(RING_SIZE + 1)]
        self.frames.clear()
        self.log.clear()
        self._auto = 0
        self._emit(0, "reset", f"演练重置：四个队列容量均为 {self.capacity}")
        return self.snapshot()

    def preset_deadlock(self) -> dict[str, Any]:
        """一键预置死锁：三个环内队列全部填满同跳数帧。

        填满瞬间三队首都要先入下游（remaining>1）且下游全满，
        立即构成“三个队首同时等待空位”的死锁。
        """
        self.reset()
        n = 0
        # 轮转投满三个环内队列；跳数取容量+2，保证没有帧处于最后一跳
        hops = self.capacity + 2
        target = self.capacity * RING_SIZE
        qi = 0
        while n < target:
            self._auto += 1
            fid = f"A{self._auto}"
            # 直接走内部入队（此时为 NORMAL 且队列未满）
            frame = Frame(fid=fid, hops=hops, remaining=hops, queue=qi,
                          accepted_at=0)
            self.queues[qi].append(frame)
            self.frames[fid] = frame
            n += 1
            qi = (qi + 1) % RING_SIZE
        self._emit(0, "preset",
                   f"预置死锁：Q0/Q1/Q2 各 {self.capacity} 帧、每帧 {hops} 跳")
        self._check_deadlock()
        return self.snapshot()

    # ------------------------------------------------------------------ #
    # 状态视图
    # ------------------------------------------------------------------ #
    def snapshot(self) -> dict[str, Any]:
        ring_view = []
        for qi in range(RING_SIZE):
            q = self.queues[qi]
            head = q[0] if q else None
            ring_view.append({
                "name": RING_NAMES[qi],
                "index": qi,
                "capacity": self.capacity,
                "frames": [f.to_dict() for f in q],
                "head_blocked": self._head_blocked(qi, self.queues),
                "head_fid": head.fid if head else None,
                "next": RING_NAMES[NEXT[qi]],
            })
        ext = self.queues[EXT]
        ext_view = {
            "name": EXT_NAME,
            "index": EXT,
            "capacity": self.capacity,
            "frames": [f.to_dict() for f in ext],
            "head_fid": ext[0].fid if ext else None,
        }
        return {
            "phase": self.phase,
            "tick": self.tick,
            "capacity": self.capacity,
            "deadlock_at": self.deadlock_at,
            "pre_unlock_remaining": sorted(self._pre_unlock),
            "ring": ring_view,
            "external": ext_view,
            "can_drop": self.phase == DEADLOCKED
                        and self._is_ring_deadlocked(self.queues),
            "ledger": [f.to_dict() for f in self.frames.values()],
            "log": list(self.log[-150:]),
        }
