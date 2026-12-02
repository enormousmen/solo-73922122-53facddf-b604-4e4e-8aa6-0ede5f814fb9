# -*- coding: utf-8 -*-
"""共享出口模式端到端演练（无 Web 依赖，可用 python -I 运行）：

    python3 -I tests/shared_egress_demo.py

两段试跑，对应值班员关心的两个问题：
  A. 两队争用：共享出口下 Q0 环网帧（1 跳、拍初始终可发，最后一跳也占
     出口）与 QX 保活帧对打，逐拍打印出口发出的帧号/来源与未发队首的
     等待原因，统计各自等待拍数，核对公平上界（QX≤1、Q0≤2）。
  B. 解锁后排空：共享模式一键预置三环 PFC 死锁 -> 死锁拍确认 Q0 队首是
     “等下游空位”而非“等出口” -> 丢 Q0 队首一帧解锁 -> 恢复期每拍持续
     向 QX 投保活帧并推进 -> 核对解锁前 8 个存量帧按实际交付全部送完、
     全程不变量成立，最后把 QX 残余也排空。

退出码 0 表示全部断言符合预期。
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import (  # noqa: E402
    PfcEngine, MODE_SHARED, QX_MAX_EGRESS_WAIT, Q0_MAX_EGRESS_WAIT, EXT,
)


def line(c="=", n=78):
    print(c * n)


def fmt_view(v):
    if not v or v.get("state") == "empty":
        return "无队首"
    fid = v.get("fid")
    if v["state"] == "sent":
        act = {"deliver": "末跳交付", "forward": "转发",
               "keepalive": "保活交付"}.get(v.get("action"), "发出")
        w = v.get("waited", 0)
        return f"已发 {fid}（{act}，空等{w}拍）"
    if v["state"] == "wait_egress":
        return f"{fid} 等出口（已空等{v.get('waited', 0)}拍）"
    if v["state"] == "wait_downstream":
        return f"{fid} 等下游空位(PFC)"
    return str(v.get("state"))


def fmt_sent(rec):
    if not rec["sent"]:
        return "—（出口空转）"
    out = []
    for s in rec["sent"]:
        tag = {"deliver": "末跳交付", "forward": "转发Q1",
               "keepalive": "保活"}.get(s["action"], s["action"])
        w = f"，空等{s['wait']}拍" if s["wait"] else ""
        out.append(f"{s['name']}:{s['fid']}（{tag}{w}）")
    return "；".join(out)


def check_invariants(eng):
    """返回违规描述列表（空列表=全部满足）。"""
    bad = []
    for r in eng.egress_trace:
        if len(r["sent"]) > 1:
            bad.append(f"t{r['tick']} 每拍发出 {len(r['sent'])} 帧")
        q0, qx = r["q0"], r["qx"]
        if q0["state"] == "wait_egress" and q0["waited"] > Q0_MAX_EGRESS_WAIT:
            bad.append(f"t{r['tick']} Q0 空等 {q0['waited']} > {Q0_MAX_EGRESS_WAIT}")
        if qx["state"] == "wait_egress" and qx["waited"] > QX_MAX_EGRESS_WAIT:
            bad.append(f"t{r['tick']} QX 空等 {qx['waited']} > {QX_MAX_EGRESS_WAIT}")
        for s in r["sent"]:
            cap = QX_MAX_EGRESS_WAIT if s["queue"] == EXT else Q0_MAX_EGRESS_WAIT
            if s["wait"] > cap:
                bad.append(f"t{r['tick']} {s['name']} {s['fid']} 实测空等 {s['wait']} > {cap}")
        eligible = q0["state"] in ("sent", "wait_egress") or \
            qx["state"] in ("sent", "wait_egress")
        if eligible and not r["sent"]:
            bad.append(f"t{r['tick']} 有可发队首但出口空转")
    return bad


def part_a_contention():
    line()
    print("A. 两队争用：共享物理出口，Q0 环网帧与 QX 保活帧每拍合计至多 1 帧")
    line("-")
    eng = PfcEngine(capacity=10, egress_mode=MODE_SHARED)
    for i in range(1, 7):
        eng.inject_ring(f"R{i}", hops=1, qi=0)   # 1 跳：Q0 最后一跳，始终可发且占出口
    for i in range(1, 7):
        eng.inject_external(f"K{i}")             # 保活帧：有帧即可发
    print("开局：Q0=[R1..R6]（各 1 跳），QX=[K1..K6]；仲裁：保活优先，")
    print(f"      QX 连续落空上限 {QX_MAX_EGRESS_WAIT} 拍、Q0 上限 {Q0_MAX_EGRESS_WAIT} 拍，触顶强制发。")
    print()
    print(f"{'拍':>3} | {'本拍出口发出':<34} | {'Q0 队首':<26} | QX 队首")
    print("-" * 104)
    for _ in range(12):
        eng.step()
        r = eng.egress_trace[-1]
        print(f"t{r['tick']:>2}  | {fmt_sent(r):<34} | {fmt_view(r['q0']):<26} | {fmt_view(r['qx'])}")

    stats = eng.egress_stats
    print()
    print("等待统计（按帧实测空等拍数汇总）：")
    for qi, label in ((0, "Q0 环网"), (EXT, "QX 保活")):
        st = stats[qi]
        avg = st["wait_sum"] / st["sent"] if st["sent"] else 0
        print(f"    {label}: 发出 {st['sent']} 帧，空等合计 {st['wait_sum']} 拍，"
              f"平均 {avg:.2f} 拍，最大 {st['wait_max']} 拍")
    waits = {f.fid: f.egress_wait for f in eng.frames.values()
             if f.status == "delivered" and f.egress_wait is not None}
    print(f"    逐帧空等：Q0 { {k: v for k, v in waits.items() if k.startswith('R')} }")
    print(f"              QX { {k: v for k, v in waits.items() if k.startswith('K')} }")

    bad = check_invariants(eng)
    q0_ok = all(eng.frames[f"R{i}"].status == "delivered" for i in range(1, 7))
    qx_ok = all(eng.frames[f"K{i}"].status == "delivered" for i in range(1, 7))
    seq = [r["sent"][0]["name"] for r in eng.egress_trace]
    rhythm_ok = seq[:6] == ["QX", "QX", "Q0", "QX", "QX", "Q0"]
    ok = not bad and q0_ok and qx_ok and rhythm_ok
    print()
    print(f"    节奏前 6 拍来源：{seq[:6]}（期望 QX,QX,Q0,QX,QX,Q0）=> {'符合' if rhythm_ok else '不符'}")
    print(f"    12 帧全部交付：Q0={q0_ok} QX={qx_ok}；不变量违规：{bad or '无'}")
    line("=")
    print("A 段结论：", "两队争用符合预期 ✔" if ok else f"存在不符项 ✗ {bad}")
    line("=")
    return ok


def part_b_drain_after_unlock():
    line()
    print("B. 解锁后的排空：共享出口 + 三环 PFC 死锁 + 丢一帧 + 持续猛投 QX")
    line("-")
    eng = PfcEngine(capacity=3, egress_mode=MODE_SHARED)
    eng.preset_deadlock(egress_mode=MODE_SHARED)
    print("预置：Q0/Q1/Q2 各 3 帧（A1..A9，每帧 5 跳），三环全满、三队首均等下游空位。")

    # 死锁态先走一拍并投一个 QX 帧，展示“等下游空位”与“等出口”的区别
    eng.inject_external("Kd1")
    eng.step()
    r = eng.egress_trace[-1]
    print(f"死锁拍 t{r['tick']}：{fmt_sent(r)}")
    print(f"    Q0 队首判定：{fmt_view(r['q0'])}")
    print(f"    QX 队首判定：{fmt_view(r['qx'])}")
    print("    => Q0 是 PFC 等下游空位，不是共享出口争用；死锁判定仍以三队首等下游为准。")

    pre = set(eng._pre_unlock)
    eng.drop_head(0)  # 丢 Q0 队首 A1（仅一帧）
    print(f"丢帧解锁：丢弃 Q0 队首 A1；解锁前存量 {len(pre)} 帧，"
          "按实际交付/丢弃逐帧扣减，进入恢复期。")
    print()
    print(f"{'拍':>3} | {'本拍出口发出':<40} | Q0 / QX 队首判定")
    print("-" * 104)

    kseq = 0
    qx_accepted = 1   # 死锁拍前投入的 Kd1（QX 初始为空，必然收下）
    qx_rejected = 0
    ring_rejected = 0
    guard = 0
    while eng.phase != "NORMAL" and guard < 200:
        guard += 1
        kseq += 1
        rr = eng.inject_external(f"K{kseq}")   # 每拍持续投 QX
        qx_accepted += int(rr["accepted"])
        qx_rejected += int(not rr["accepted"])
        ring = eng.inject_ring(f"N{guard}", hops=3, qi=guard % 3)  # 环内新帧应全部退回
        ring_rejected += int(not ring["accepted"])
        eng.step()
        rec = eng.egress_trace[-1]
        print(f"t{rec['tick']:>2}  | {fmt_sent(rec):<40} | "
              f"Q0[{fmt_view(rec['q0'])}] QX[{fmt_view(rec['qx'])}]")

    print()
    print(f"恢复期推进 {guard} 拍后阶段：{eng.phase}（期望 NORMAL）")
    print(f"    持续投 QX：尝试 {kseq} 帧，收下 {qx_accepted}、队列满退回 {qx_rejected}")
    print(f"    同期环内新帧尝试 {guard} 个，退回 {ring_rejected} 个（期望全部退回）")

    delivered_pre = [fid for fid in pre if eng.frames[fid].status == "delivered"]
    dropped_pre = [fid for fid in pre if eng.frames[fid].status == "dropped"]
    unfinished = [fid for fid in pre
                  if eng.frames[fid].status not in ("delivered", "dropped")]
    print(f"    解锁前存量 {len(pre)} 帧：实际交付 {len(delivered_pre)}、"
          f"丢弃 {dropped_pre}、未完成 {unfinished}（期望交付 8、丢弃 ['A1']、无遗留）")

    # 不再投新帧，把 QX 残余送完
    g = 0
    while eng.queues[EXT] and g < 100:
        eng.step()
        g += 1
    k_delivered = sum(1 for f in eng.frames.values()
                      if f.fid.startswith("K") and f.status == "delivered")
    print(f"    之后再推进 {g} 拍排空 QX 残余；QX 保活帧累计交付 {k_delivered} "
          f"（收下 {qx_accepted}，应相等），QX 剩余 {len(eng.queues[EXT])}")

    bad = check_invariants(eng)
    st0, stx = eng.egress_stats[0], eng.egress_stats[EXT]
    print(f"    共享出口统计：Q0 发出 {st0['sent']}（最大空等 {st0['wait_max']} 拍）；"
          f"QX 发出 {stx['sent']}（最大空等 {stx['wait_max']} 拍）")
    print(f"    全程不变量（每拍≤1帧/公平上界/工作守恒/容量）违规：{bad or '无'}")

    r = eng.inject_ring("R-OK", hops=2, qi=0)
    resume_ok = r["accepted"]
    print(f"    恢复正常后环内新帧 R-OK 入队：accepted={r['accepted']}（期望 True）")

    ok = (eng.phase == "NORMAL" and len(delivered_pre) == 8
          and dropped_pre == ["A1"] and not unfinished
          and ring_rejected == guard and k_delivered == qx_accepted
          and not bad and resume_ok)
    line("=")
    print("B 段结论：", "解锁后排空符合预期 ✔" if ok else f"存在不符项 ✗ {bad}")
    line("=")
    return ok


def main():
    ok_a = part_a_contention()
    print()
    ok_b = part_b_drain_after_unlock()
    print()
    line("=")
    print("共享出口演练总结论：", "两段试跑全部符合预期 ✔"
          if ok_a and ok_b else "存在不符项 ✗")
    line("=")
    return 0 if ok_a and ok_b else 1


if __name__ == "__main__":
    raise SystemExit(main())
