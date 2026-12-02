# -*- coding: utf-8 -*-
"""端到端场景演练（无 Web 依赖，可用 python -I 运行）：

    python3 -I tests/scenario_demo.py

流程：预置三环死锁 -> 单步确认环冻结 -> 丢一个队首 ->
恢复期每个 tick 都连续投环内新帧并推进 -> 存量帧送完 ->
验证新帧恢复入队；全程穿插环外帧证明其照常收发。
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import PfcEngine  # noqa: E402


def line(c="-", n=72):
    print(c * n)


def show(eng, title):
    s = eng.snapshot()
    print(f"[tick {s['tick']:>2}] {title} 阶段={s['phase']} "
          f"待排空存量={s['pre_unlock_remaining']}")
    for q in s["ring"]:
        cells = [f"{f['fid']}(剩{f['remaining']})" for f in q["frames"]]
        flag = " [队首等空位]" if q["head_blocked"] else ""
        print(f"    {q['name']} -> {q['next']}  {cells}{flag}")
    ext = [f["fid"] for f in s["external"]["frames"]]
    print(f"    {s['external']['name']}（环外）{ext}")


def main():
    eng = PfcEngine(capacity=3)

    line("=")
    print("1. 一键预置死锁：Q0/Q1/Q2 各 3 帧、每帧 5 跳，三环全满")
    line("=")
    eng.preset_deadlock()
    show(eng, "预置完成")

    line()
    print("2. 死锁态单步推进两次：环上应完全冻结，环外帧仍可交付")
    line()
    eng.inject_external("X1")
    eng.step()
    show(eng, "step")
    eng.step()
    show(eng, "step")

    line()
    print("3. 三个队首都在等空位 -> 仅此时允许丢帧，选择丢 Q1 队首（只丢一帧）")
    line()
    pre = set(eng._pre_unlock)
    eng.drop_head(1)
    show(eng, "丢帧后")
    dropped = [fid for fid, f in eng.frames.items() if f.status == "dropped"]
    print(f"    被丢帧：{dropped}；待排空存量帧：{sorted(pre - set(dropped))}")

    line()
    print("4. 恢复期：每个 tick 都向三个队列轮流投新帧（不断投），再单步推进")
    line()
    n = 0
    rejected, accepted_during_recovery = 0, 0
    ext_seq = 0
    guard = 0
    while eng.phase != "NORMAL" and guard < 100:
        guard += 1
        for qi in range(3):
            n += 1
            r = eng.inject_ring(f"N{n}", hops=3, qi=qi)
            if r["accepted"]:
                accepted_during_recovery += 1
            else:
                rejected += 1
        # 每隔几个 tick 投一个环外帧，验证环外全程照常
        ext_seq += 1
        eng.inject_external(f"X{ext_seq + 1}")
        eng.step()
        show(eng, "边投边转发")

    line()
    print("5. 恢复期结束，核对结果")
    line()
    print(f"    恢复期内环内新帧：退回 {rejected} 个，插队成功 {accepted_during_recovery} 个")
    leftover = [fid for fid in pre
                if eng.frames[fid].status != "delivered"
                and eng.frames[fid].status != "dropped"]
    print(f"    解锁前存量帧未送完的：{leftover}（应为空）")
    delivered_pre = [fid for fid in pre
                     if eng.frames[fid].status == "delivered"]
    print(f"    解锁前存量帧交付数：{len(delivered_pre)}（应为 8）")

    r = eng.inject_ring("R1", hops=2, qi=0)
    print(f"    恢复正常后投环内帧 R1：accepted={r['accepted']}（应为 True）")
    eng.step()
    print(f"    R1 当前位置：Q{eng.frames['R1'].queue}，"
          f"剩余跳数 {eng.frames['R1'].remaining}")

    ext_delivered = [fid for fid, f in eng.frames.items()
                     if fid.startswith("X") and f.status == "delivered"]
    print(f"    环外帧交付记录：{sorted(ext_delivered)}（全程不受影响）")

    ok = (
        eng.phase == "NORMAL"
        and accepted_during_recovery == 0
        and not leftover
        and len(delivered_pre) == 8
        and r["accepted"]
        and len(ext_delivered) == ext_seq + 1
    )
    line("=")
    print("演练结论：", "全部符合预期 ✔" if ok else "存在不符项 ✗")
    line("=")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
