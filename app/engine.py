# -*- coding: utf-8 -*-
"""PFC（基于优先级的流控）环网死锁演练核心引擎。

拓扑：三个等容量 FIFO 队列 Q0 -> Q1 -> Q2 -> Q0 连成环，
另有一个环外队列 QX 作为保活帧队列。

两种出口模式（开局由网页选择，reset/preset 时设定）：

- ``independent`` 独立出口（原规则）：Q0 的环网发送与 QX 的保活发送
  各走各的物理出口，同一 tick 两边队首都可发出一帧。
- ``shared`` 共享物理出口（本次新增）：环网业务（Q0 队首）与保活帧
  （QX 队首）共用同一个物理出口，**每拍合计至多发一帧**。
  * 一律按拍初快照状态判断队首能否发出；
  * Q0 沿用原背压规则：剩余跳数 >1 时须等 Q1 有空位才能搬移，
    剩余跳数 ==1 的最后一跳直接交付——但在共享模式下最后一跳也
    占用出口，要参与仲裁；
  * QX 有帧即可发，无下游背压；
  * 只要存在可发队首，出口本拍必发（不空转）；
  * 仲裁带硬公平上限：同一队首连续可发而未被选中时，
    QX 最多空等 1 拍、Q0 最多空等 2 拍，触顶下一拍强制发送
    （常规情况下保活 QX 优先）。

其余规则沿用原演练模型：
1. 环内帧每经过一个队列记一跳；最后一跳直接交付，
   其余各跳必须等下一个队列出现空位才能搬移（背压/PFC 暂停）。
2. 每个 tick 三个队列按同一份快照同时推进，保证 FIFO 语义。
3. **仅当三个环内队首都在等下游空位**（三环全满、无人可交付）
   才判定 PFC 死锁；Q0 因共享出口仲裁而“等出口”不算死锁条件。
4. 死锁解除后进入恢复期：解锁前已收下的环内帧按**实际交付/丢弃**
   逐帧扣减存量，必须全部送完，期间环内新帧一律退回；
   持续向 QX 投保活帧也不能挡住存量排空（公平上限保证 Q0 获得出口）。
5. 恢复完成后回到正常态，环内恢复正常入队。

引擎本身只依赖标准库，方便用 ``python -I`` 离线测试。
"""

from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any

NORMAL = "NORMAL"          # 正常态：环内可入队、可转发
DEADLOCKED = "DEADLOCKED"  # 死锁态：三个队首都被背压，等待丢帧
RECOVERING = "RECOVERING"  # 恢复期：排空解锁前的存量帧，拒收环内新帧

MODE_INDEPENDENT = "independent"  # 独立出口：Q0/QX 每拍各可发一帧（原行为）
MODE_SHARED = "shared"            # 共享出口：Q0/QX 每拍合计至多一帧
EGRESS_MODES = (MODE_INDEPENDENT, MODE_SHARED)

RING_SIZE = 3
EXT = RING_SIZE            # 环外队列下标
NEXT = [1, 2, 0]           # 环内下游：Q0->Q1, Q1->Q2, Q2->Q0
RING_NAMES = ["Q0", "Q1", "Q2"]
EXT_NAME = "QX"

# 共享出口仲裁的公平上限（同一队首连续可发时最多空等的拍数）
QX_MAX_EGRESS_WAIT = 1
Q0_MAX_EGRESS_WAIT = 2

EGRESS_TRACE_LIMIT = 200   # 引擎内保留的逐拍出口记录上限
EGRESS_TRACE_VIEW = 100    # 状态视图返回的最近记录数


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
    egress_waited  当前队首任期内，可发但未获共享出口的连续拍数
    egress_wait    经出口发出时实际空等的拍数（台账/统计用）
    """

    fid: str
    hops: int
    remaining: int
    queue: int
    accepted_at: int
    status: str = "queued"
    note: str = ""
    egress_waited: int = 0
    egress_wait: int | None = None

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["fid"] = str(self.fid)
        return d


class PfcEngine:
    def __init__(self, capacity: int = 3,
                 egress_mode: str = MODE_INDEPENDENT) -> None:
        if not isinstance(capacity, int) or isinstance(capacity, bool) or capacity < 1:
            raise EngineError("队列容量必须为正整数")
        self.capacity = capacity
        self.egress_mode = self._validate_mode(egress_mode)
        self.phase: str = NORMAL
        self.tick: int = 0
        self.deadlock_at: int | None = None
        # 解锁前入环、且尚未交付/丢弃的帧编号集合，用于恢复期判定
        self._pre_unlock: set[str] = set()
        self.queues: list[list[Frame]] = [[] for _ in range(RING_SIZE + 1)]
        self.frames: dict[str, Frame] = {}
        self.log: list[dict[str, Any]] = []
        # 逐拍共享出口记录（Q0/QX 发出了谁、没发的队首在等什么）
        self.egress_trace: list[dict[str, Any]] = []
        # 按出口来源队列汇总的争用等待统计
        self.egress_stats: dict[int, dict[str, Any]] = {
            qi: {
                "name": RING_NAMES[qi] if qi < RING_SIZE else EXT_NAME,
                "sent": 0, "wait_sum": 0, "wait_max": 0,
            }
            for qi in range(RING_SIZE + 1)
        }
        # 共享出口公平仲裁的“同一队首任期”计数：
        # _egress_head_id[qi] 记录当前跟踪的队首对象 id，
        # _egress_skips[qi] 是该队首此前连续“拍初可发但落选”的拍数。
        # 队首对象一换（发出或被重建顺序中的新队首取代）即清零，
        # 避免把上一个队首的等待记到新队首头上。
        self._egress_head_id: dict[int, int | None] = {0: None, EXT: None}
        self._egress_skips: dict[int, int] = {0: 0, EXT: 0}
        self._auto = 0

    @staticmethod
    def _validate_mode(mode: Any) -> str:
        if mode not in EGRESS_MODES:
            raise EngineError(
                f"出口模式必须是 {MODE_INDEPENDENT}（独立出口）或 "
                f"{MODE_SHARED}（共享出口）")
        return mode

    # ------------------------------------------------------------------ #
    # 内部工具
    # ------------------------------------------------------------------ #
    def _emit(self, tick: int, kind: str, message: str,
              fids: list[str] | None = None) -> None:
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

    def _refresh_head_skip(self, qi: int,
                           head: Frame | None) -> int:
        """同步某出口队列当前队首的任期计数，返回该队首此前的连续落选拍数。

        队首对象与上一拍跟踪的不是同一个（已发出 / 重建后换了队首）
        时，计数清零重新起算。
        """
        if head is None:
            self._egress_head_id[qi] = None
            self._egress_skips[qi] = 0
            return 0
        if self._egress_head_id[qi] != id(head):
            self._egress_head_id[qi] = id(head)
            self._egress_skips[qi] = 0
        return self._egress_skips[qi]

    def _arbitrate_shared(self, q0_head: Frame | None, qx_head: Frame | None,
                          q0_skip: int, qx_skip: int) -> int | None:
        """共享出口一拍一帧的仲裁，返回本拍获发队列下标（0 或 EXT）。

        判定全部基于拍初状态，调用方只传入“拍初可发”的队首及其
        当前任期已落选拍数：
        - 只有一个可发队首：直接发给它（出口不空转）；
        - 两个都可发：常规保活 QX 优先；
        - 硬公平上限：QX 队首已连续空等 1 拍、或 Q0 队首已连续空等
          2 拍时，该队首本拍强制获发，保证等待上界；
        - 两者同时触顶（正常不会出现）时，等待更久者优先，平局 QX。
        """
        if q0_head is None and qx_head is None:
            return None
        if q0_head is None:
            return EXT
        if qx_head is None:
            return 0
        qx_forced = qx_skip >= QX_MAX_EGRESS_WAIT
        q0_forced = q0_skip >= Q0_MAX_EGRESS_WAIT
        if qx_forced and not q0_forced:
            return EXT
        if q0_forced and not qx_forced:
            return 0
        if qx_forced and q0_forced:
            return EXT if qx_skip >= q0_skip else 0
        return EXT  # 常规仲裁：保活帧优先

    def _bump_loser_skip(self, qi: int, head: Frame) -> int:
        """可发但仲裁落选：当前队首连续空等计数 +1，并同步到帧字段。"""
        self._egress_skips[qi] += 1
        head.egress_waited = self._egress_skips[qi]
        return self._egress_skips[qi]

    def _clear_head_tracking(self, qi: int) -> None:
        """队首本拍获发离开后清空跟踪，下一拍按新队首重新起算。"""
        self._egress_head_id[qi] = None
        self._egress_skips[qi] = 0

    def _record_egress_sent(self, qi: int, wait: int) -> None:
        st = self.egress_stats[qi]
        st["sent"] += 1
        st["wait_sum"] += wait
        if wait > st["wait_max"]:
            st["wait_max"] = wait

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
        if not isinstance(qi, int) or isinstance(qi, bool) or qi not in range(RING_SIZE):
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
        """向环外队列 QX 投一帧（保活帧）；任何阶段都照常收发。"""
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
        self._emit(self.tick, "inject", f"环外保活帧 {fid} 进入 {EXT_NAME}", [fid])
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
        """推进一个 tick：拍初快照同时判定，出口仲裁后每拍至多一发。"""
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

        # 拍初 QX 队首（QX 有帧即可发）
        qx_head: Frame | None = snapshot[EXT][0] if snapshot[EXT] else None

        # 共享模式：先按拍初状态做一次仲裁（Q0 仅在背压可发时作为候选）。
        # 公平计数按“同一队首对象”维护，队首更换即清零。
        if self.egress_mode == MODE_SHARED:
            q0_snap_head = snapshot[0][0] if snapshot[0] else None
            q0_skip = self._refresh_head_skip(0, q0_snap_head)
            qx_skip = self._refresh_head_skip(EXT, qx_head)
            q0_blocked_now = (
                q0_snap_head is not None
                and q0_snap_head.remaining > 1
                and len(snapshot[NEXT[0]]) >= self.capacity)
            q0_candidate = q0_snap_head if q0_snap_head is not None and not q0_blocked_now else None
            choice = self._arbitrate_shared(
                q0_candidate, qx_head if qx_head is not None else None,
                q0_skip if q0_candidate is not None else 0,
                qx_skip if qx_head is not None else 0)
            q0_egress_send = choice == 0
            qx_egress_send = choice == EXT
        else:
            choice = None
            q0_egress_send = False   # 独立模式在环内循环里按原规则处理
            qx_egress_send = qx_head is not None

        egress_sent: list[dict[str, Any]] = []
        q0_view: dict[str, Any] = {}
        qx_view: dict[str, Any] = {}

        # 1) 各环内队列队首基于同一份快照判定（无同 tick 串位/连锁）
        for qi in range(RING_SIZE):
            old_q = snapshot[qi]
            if not old_q:
                continue
            head = old_q[0]

            if qi == 0:
                # ---- Q0：沿用原背压规则；共享模式下发出还要过出口仲裁 ----
                q0_downstream_full = (
                    head.remaining > 1 and len(snapshot[NEXT[0]]) >= self.capacity)
                if q0_downstream_full:
                    # 等下游空位（PFC），不是等出口；本拍不占出口
                    blocked.append(head.fid)
                    head.egress_waited = self._egress_skips[0]
                    q0_view = {
                        "fid": head.fid, "state": "wait_downstream",
                        "action": None, "waited": self._egress_skips[0],
                        "reason": f"Q1 已满 {len(snapshot[1])}/{self.capacity}，"
                                  "Q0 队首等下游空位（PFC）",
                    }
                    continue

                # 拍初可发（最后一跳直交，或下游有空位可搬）
                if self.egress_mode == MODE_SHARED and not q0_egress_send:
                    # 仲裁没轮到 Q0：队首留原位，记一次“等出口”
                    waited_now = self._bump_loser_skip(0, head)
                    q0_view = {
                        "fid": head.fid, "state": "wait_egress",
                        "action": None, "waited": waited_now,
                        "reason": "共享出口本拍发给 QX，Q0 队首等出口",
                    }
                    continue

                # Q0 获发（独立模式恒可发；共享模式仲裁胜出）
                wait = self._egress_skips[0] if self.egress_mode == MODE_SHARED else 0
                head.egress_waited = wait
                head.egress_wait = wait
                self._record_egress_sent(0, wait)
                if head.remaining <= 1:
                    # 最后一跳：直接交付；共享模式下这一跳同样占用出口
                    head.remaining = 0
                    head.queue = -1
                    head.status = "delivered"
                    if self.egress_mode == MODE_SHARED:
                        head.note = (f"tick {tick} 经共享出口由 Q0 最后一跳交付"
                                     f"（出口空等 {wait} 拍）")
                    else:
                        head.note = f"tick {tick} 由 {RING_NAMES[qi]} 最后一跳交付"
                    delivered.append(head.fid)
                    displaced.add(id(head))
                    self._pre_unlock.discard(head.fid)
                    action = "deliver"
                else:
                    # 下游有空位：搬移到 Q1 队尾，剩余跳数 -1
                    head.remaining -= 1
                    head.queue = NEXT[qi]
                    head.egress_waited = 0  # 进入 Q1，开启新的队首任期
                    new_ring[NEXT[qi]].append(head)
                    moved.append(head.fid)
                    displaced.add(id(head))
                    action = "forward"
                egress_sent.append({"fid": head.fid, "queue": 0,
                                    "name": RING_NAMES[0], "action": action,
                                    "wait": wait})
                q0_view = {"fid": head.fid, "state": "sent", "action": action,
                            "waited": wait}
                self._clear_head_tracking(0)
                continue

            # ---- Q1 / Q2：原规则（不参与 Q0/QX 共享出口仲裁）----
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
                head.egress_waited = 0
                new_ring[NEXT[qi]].append(head)
                moved.append(head.fid)
                displaced.add(id(head))
            else:
                # 背压：队首留队，整列 FIFO 等待
                blocked.append(head.fid)

        if not q0_view:
            q0_view = {"fid": None, "state": "empty", "action": None,
                       "waited": 0, "reason": "Q0 无队首"}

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

        # 3) QX 保活队列：独立模式每拍队首直接交付；共享模式按仲裁结果发送
        ext = self.queues[EXT]
        if qx_egress_send and qx_head is not None:
            # qx_head 取自拍初快照；正常情况下它仍是 ext 队首
            if ext and ext[0] is qx_head:
                f = ext.pop(0)
            else:  # 防御性按编号摘除
                f = next(x for x in ext if x.fid == qx_head.fid)
                ext.remove(f)
            wait = self._egress_skips[EXT] if self.egress_mode == MODE_SHARED else 0
            f.egress_waited = wait
            f.egress_wait = wait
            self._record_egress_sent(EXT, wait)
            f.queue = -1
            f.status = "delivered"
            if self.egress_mode == MODE_SHARED:
                f.note = (f"tick {tick} 经共享出口作为保活帧交付"
                          f"（出口空等 {wait} 拍）")
            else:
                f.note = f"tick {tick} 经 {EXT_NAME} 直接交付"
            egress_sent.append({"fid": f.fid, "queue": EXT,
                                "name": EXT_NAME, "action": "keepalive",
                                "wait": wait})
            qx_view = {"fid": f.fid, "state": "sent", "action": "keepalive",
                       "waited": wait}
            self._clear_head_tracking(EXT)
            if self.egress_mode == MODE_INDEPENDENT:
                self._emit(tick, "deliver", f"环外帧 {f.fid} 照常交付", [f.fid])
        elif qx_head is not None:
            # 共享仲裁未轮到 QX：队首留原位，记一次“等出口”
            waited_now = self._bump_loser_skip(EXT, qx_head)
            qx_view = {"fid": qx_head.fid, "state": "wait_egress",
                       "action": None, "waited": waited_now,
                       "reason": "共享出口本拍发给 Q0，QX 队首等出口"}
        else:
            qx_view = {"fid": None, "state": "empty", "action": None,
                       "waited": 0, "reason": "QX 无帧"}

        # 4) 逐拍出口记录 + 共享模式事件日志
        record = {
            "tick": tick,
            "mode": self.egress_mode,
            "sent": egress_sent,
            "q0": q0_view,
            "qx": qx_view,
            "idle": self.egress_mode == MODE_SHARED and not egress_sent,
        }
        self.egress_trace.append(record)
        if len(self.egress_trace) > EGRESS_TRACE_LIMIT:
            del self.egress_trace[:-EGRESS_TRACE_LIMIT]

        if self.egress_mode == MODE_SHARED:
            self._emit(tick, "egress", self._format_egress_log(record),
                       [s["fid"] for s in egress_sent])

        # 5) 阶段迁移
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

    @staticmethod
    def _format_egress_log(rec: dict[str, Any]) -> str:
        """把一拍的出口记录压成一行事件日志。"""
        parts: list[str] = []
        for s in rec["sent"]:
            if s["name"] == "Q0":
                act = "最后一跳交付" if s["action"] == "deliver" else "转发 Q1"
                tail = f"，空等 {s['wait']} 拍" if s["wait"] > 0 else ""
                parts.append(f"Q0 发出环网帧 {s['fid']}（{act}{tail}）")
            else:
                tail = f"，空等 {s['wait']} 拍" if s["wait"] > 0 else ""
                parts.append(f"QX 发出保活帧 {s['fid']}{tail}")
        if not parts:
            parts.append("Q0/QX 均无可发队首，出口空转")
        q0, qx = rec["q0"], rec["qx"]
        if q0.get("state") == "wait_egress":
            parts.append(f"Q0 队首 {q0['fid']} 等出口（已空等 {q0['waited']} 拍）")
        elif q0.get("state") == "wait_downstream":
            parts.append(f"Q0 队首 {q0['fid']} 等下游空位")
        if qx.get("state") == "wait_egress":
            parts.append(f"QX 队首 {qx['fid']} 等出口（已空等 {qx['waited']} 拍）")
        return "共享出口：" + "；".join(parts)

    # ------------------------------------------------------------------ #
    # 死锁丢帧
    # ------------------------------------------------------------------ #
    def drop_head(self, qi: int) -> dict[str, Any]:
        """死锁态下丢弃指定环内队列的队首（一次只允许丢一帧）。"""
        if not isinstance(qi, int) or isinstance(qi, bool) or qi not in range(RING_SIZE):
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
    # 预置 / 重置 / 样例
    # ------------------------------------------------------------------ #
    def reset(self, capacity: int | None = None,
              egress_mode: str | None = None) -> dict[str, Any]:
        """清空全部状态，可同时调整队列容量与出口模式。"""
        if capacity is not None:
            if not isinstance(capacity, int) or isinstance(capacity, bool) or capacity < 1:
                raise EngineError("队列容量必须为正整数")
            self.capacity = capacity
        if egress_mode is not None:
            self.egress_mode = self._validate_mode(egress_mode)
        self.phase = NORMAL
        self.tick = 0
        self.deadlock_at = None
        self._pre_unlock.clear()
        self.queues = [[] for _ in range(RING_SIZE + 1)]
        self.frames.clear()
        self.log.clear()
        self.egress_trace.clear()
        for st in self.egress_stats.values():
            st["sent"] = 0
            st["wait_sum"] = 0
            st["wait_max"] = 0
        self._egress_head_id = {0: None, EXT: None}
        self._egress_skips = {0: 0, EXT: 0}
        self._auto = 0
        mode_txt = ("共享物理出口（Q0/QX 每拍合计至多 1 帧）"
                    if self.egress_mode == MODE_SHARED
                    else "独立出口（Q0/QX 每拍各可发一帧，原规则）")
        self._emit(0, "reset",
                   f"演练重置：四个队列容量均为 {self.capacity}；出口模式：{mode_txt}")
        return self.snapshot()

    def preset_deadlock(self, egress_mode: str | None = None) -> dict[str, Any]:
        """一键预置死锁：三个环内队列全部填满同跳数帧。

        填满瞬间三队首都要先入下游（remaining>1）且下游全满，
        立即构成“三个队首同时等待空位”的死锁。
        可顺带切换出口模式（开局选择）。
        """
        self.reset(egress_mode=egress_mode)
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
        mode_txt = "共享出口" if self.egress_mode == MODE_SHARED else "独立出口"
        self._emit(0, "preset",
                   f"预置死锁（{mode_txt}）：Q0/Q1/Q2 各 {self.capacity} 帧、"
                   f"每帧 {hops} 跳")
        self._check_deadlock()
        return self.snapshot()

    def load_contention_scenario(self, q0_frames: int = 6,
                                 qx_frames: int = 6,
                                 capacity: int = 10) -> dict[str, Any]:
        """网页“两队争用”样例：共享出口下 Q0 环网帧与 QX 保活帧对打。

        Q0 帧全部设为 1 跳（在 Q0 即最后一跳，拍初始终可发，
        且最后一跳同样占用出口）；QX 帧有帧即可发。
        这样连续推进即可观察仲裁节奏与各自等待拍数。
        """
        if not (1 <= q0_frames <= 50 and 1 <= qx_frames <= 50):
            raise EngineError("争用样例帧数量必须在 1..50 之间")
        self.reset(capacity=capacity, egress_mode=MODE_SHARED)
        for i in range(1, q0_frames + 1):
            fid = f"R{i}"
            frame = Frame(fid=fid, hops=1, remaining=1, queue=0, accepted_at=0)
            self.queues[0].append(frame)
            self.frames[fid] = frame
        for i in range(1, qx_frames + 1):
            fid = f"K{i}"
            frame = Frame(fid=fid, hops=0, remaining=0, queue=EXT, accepted_at=0)
            self.queues[EXT].append(frame)
            self.frames[fid] = frame
        self._emit(0, "preset",
                   f"两队争用样例（共享出口）：Q0 有 {q0_frames} 个 1 跳环网帧 "
                   f"R1..R{q0_frames}，QX 有 {qx_frames} 个保活帧 K1..K{qx_frames}；"
                   "逐拍推进可看出口仲裁与等待拍数")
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
            "egress_mode": self.egress_mode,
            "deadlock_at": self.deadlock_at,
            "pre_unlock_remaining": sorted(self._pre_unlock),
            "ring": ring_view,
            "external": ext_view,
            "egress_trace": list(self.egress_trace[-EGRESS_TRACE_VIEW:]),
            "egress_stats": {str(qi): dict(st)
                             for qi, st in self.egress_stats.items()},
            "can_drop": self.phase == DEADLOCKED
                        and self._is_ring_deadlocked(self.queues),
            "ledger": [f.to_dict() for f in self.frames.values()],
            "log": list(self.log[-150:]),
        }
