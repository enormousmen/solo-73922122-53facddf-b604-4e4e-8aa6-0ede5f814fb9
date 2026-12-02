# -*- coding: utf-8 -*-
"""Flask 路由层：把 PfcEngine 暴露为演练页面 + JSON API。

API：
  GET  /api/state                当前完整状态
  POST /api/reset                重置（可选 capacity、egress_mode）
  POST /api/preset               一键预置三环死锁（可选 egress_mode）
  POST /api/demo/contention      载入“Q0 环网 vs QX 保活”共享出口争用样例
  POST /api/step                 单步推进
  POST /api/inject/ring          环内投帧 {fid, hops, queue}
  POST /api/inject/external      环外投帧 {fid}
  POST /api/drop                 死锁态丢队首 {queue}

egress_mode 取值：
  independent  独立出口（原规则，Q0/QX 每拍各可发一帧）
  shared       共享物理出口（Q0/QX 每拍合计至多一帧，带公平上限仲裁）
"""

from __future__ import annotations

import threading

from flask import Flask, jsonify, render_template, request

from .engine import PfcEngine, EngineError, RING_SIZE, EGRESS_MODES


def create_app() -> Flask:
    app = Flask(__name__)
    engine = PfcEngine(capacity=3)
    engine.reset()
    # 引擎状态保存在进程内存且 gunicorn 以多线程运行，所有读写加同一把锁
    lock = threading.RLock()

    def err(exc: Exception, code: int = 400):
        return jsonify({"ok": False, "error": str(exc)}), code

    def body_int(name: str, default=None, minimum=None, maximum=None):
        val = request.json.get(name, default) if request.is_json else default
        if val is None:
            raise EngineError(f"缺少参数 {name}")
        try:
            val = int(val)
        except (TypeError, ValueError) as exc:
            raise EngineError(f"参数 {name} 必须是整数") from exc
        if minimum is not None and val < minimum:
            raise EngineError(f"参数 {name} 不能小于 {minimum}")
        if maximum is not None and val > maximum:
            raise EngineError(f"参数 {name} 不能大于 {maximum}")
        return val

    def body_mode() -> str | None:
        """从 JSON body 读取可选 egress_mode 并校验。"""
        data = request.get_json(silent=True)
        if not isinstance(data, dict) or "egress_mode" not in data:
            return None
        mode = str(data.get("egress_mode") or "").strip()
        if mode not in EGRESS_MODES:
            raise EngineError(
                f"egress_mode 必须是 {EGRESS_MODES[0]} 或 {EGRESS_MODES[1]}")
        return mode

    @app.get("/")
    def index():
        return render_template("index.html", ring_size=RING_SIZE)

    @app.get("/api/state")
    def get_state():
        with lock:
            return jsonify({"ok": True, "state": engine.snapshot()})

    @app.post("/api/reset")
    def reset():
        try:
            with lock:
                capacity = None
                if request.is_json and "capacity" in request.json:
                    capacity = body_int("capacity", minimum=1, maximum=10)
                mode = body_mode()
                return jsonify({"ok": True,
                                "state": engine.reset(capacity, mode)})
        except EngineError as exc:
            return err(exc)

    @app.post("/api/preset")
    def preset():
        try:
            with lock:
                mode = body_mode()
                return jsonify({"ok": True,
                                "state": engine.preset_deadlock(mode)})
        except EngineError as exc:
            return err(exc)

    @app.post("/api/demo/contention")
    def demo_contention():
        with lock:
            return jsonify({"ok": True,
                            "state": engine.load_contention_scenario()})

    @app.post("/api/step")
    def step():
        with lock:
            return jsonify({"ok": True, "state": engine.step()})

    @app.post("/api/inject/ring")
    def inject_ring():
        try:
            with lock:
                fid = str(request.json.get("fid", "")).strip()
                hops = body_int("hops", minimum=1, maximum=20)
                qi = body_int("queue", minimum=0, maximum=RING_SIZE - 1)
                result = engine.inject_ring(fid, hops, qi)
                return jsonify({"ok": True, "result": result,
                                "state": engine.snapshot()})
        except EngineError as exc:
            return err(exc)

    @app.post("/api/inject/external")
    def inject_external():
        try:
            with lock:
                fid = str(request.json.get("fid", "")).strip()
                if not fid:
                    raise EngineError("帧编号不能为空")
                result = engine.inject_external(fid)
                return jsonify({"ok": True, "result": result,
                                "state": engine.snapshot()})
        except EngineError as exc:
            return err(exc)

    @app.post("/api/drop")
    def drop():
        try:
            with lock:
                qi = body_int("queue", minimum=0, maximum=RING_SIZE - 1)
                return jsonify({"ok": True, "state": engine.drop_head(qi)})
        except EngineError as exc:
            return err(exc)

    @app.errorhandler(404)
    def not_found(_):
        return jsonify({"ok": False, "error": "接口不存在"}), 404

    @app.errorhandler(405)
    def method_not_allowed(_):
        return jsonify({"ok": False, "error": "请求方法不允许"}), 405

    @app.errorhandler(Exception)
    def internal_error(exc):
        # 兜底：任何未预期异常也返回 JSON，避免前端拿到 HTML 错误页
        app.logger.exception("unhandled error")
        return jsonify({"ok": False, "error": f"服务器内部错误: {exc}"}), 500

    return app


app = create_app()


if __name__ == "__main__":
    # 本地调试用；容器内由 gunicorn 启动
    app.run(host="0.0.0.0", port=8000, debug=False)
