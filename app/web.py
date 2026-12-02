# -*- coding: utf-8 -*-
"""Flask 路由层：把 PfcEngine 暴露为演练页面 + JSON API。

API：
  GET  /api/state                当前完整状态
  POST /api/reset                重置（可选 capacity）
  POST /api/preset               一键预置三环死锁
  POST /api/step                 单步推进
  POST /api/inject/ring          环内投帧 {fid, hops, queue}
  POST /api/inject/external      环外投帧 {fid}
  POST /api/drop                 死锁态丢队首 {queue}
"""

from __future__ import annotations

import threading

from flask import Flask, jsonify, render_template, request

from .engine import PfcEngine, EngineError, RING_SIZE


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
                return jsonify({"ok": True, "state": engine.reset(capacity)})
        except EngineError as exc:
            return err(exc)

    @app.post("/api/preset")
    def preset():
        with lock:
            return jsonify({"ok": True, "state": engine.preset_deadlock()})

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
