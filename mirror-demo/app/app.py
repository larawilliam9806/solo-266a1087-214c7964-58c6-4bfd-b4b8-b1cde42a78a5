"""Flask 入口：镜像卷合批写入 + 掉盘在线补写演练网页。"""

from __future__ import annotations

import os

from flask import Flask, jsonify, render_template, request

from storage import MirrorError, MirrorVolume

DATA_DIR = os.environ.get("DATA_DIR", "/data")

app = Flask(__name__)
volume = MirrorVolume(DATA_DIR)


@app.errorhandler(MirrorError)
def handle_mirror_error(err: MirrorError):
    return jsonify({"error": str(err)}), err.status


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/state")
def get_state():
    return jsonify(volume.state())


@app.post("/api/write")
def write_block():
    payload = request.get_json(silent=True) or {}
    index = payload.get("index")
    data = payload.get("data", "")
    # 受理后阻塞到所在批次同步完成，再把该笔的确认结果（序号/批次号）返回
    return jsonify(volume.submit_write(_as_int(index), data))


@app.post("/api/read")
def read_block():
    payload = request.get_json(silent=True) or {}
    index = payload.get("index")
    target = payload.get("target", "primary")
    return jsonify(volume.read_block(_as_int(index), target))


@app.post("/api/disconnect")
def disconnect():
    return jsonify(volume.disconnect_secondary())


@app.post("/api/reconnect")
def reconnect():
    return jsonify(volume.reconnect_secondary())


@app.post("/api/delay")
def set_delay():
    payload = request.get_json(silent=True) or {}
    return jsonify(volume.set_delay(_as_int(payload.get("delay_ms"))))


@app.post("/api/primary-delay")
def set_primary_delay():
    payload = request.get_json(silent=True) or {}
    return jsonify(volume.set_primary_delay(_as_int(payload.get("delay_ms"))))


@app.post("/api/fail-next")
def fail_next():
    return jsonify(volume.arm_fail_next())


@app.post("/api/reset")
def reset():
    return jsonify(volume.reset())


def _as_int(value) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        raise MirrorError("参数必须是整数")


if __name__ == "__main__":
    # threaded=True：值班员可在网页同时发出多笔独立写请求，各自阻塞等待批次确认
    app.run(host="0.0.0.0", port=5000, threaded=True)
