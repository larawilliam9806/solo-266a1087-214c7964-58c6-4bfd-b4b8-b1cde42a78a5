"""镜像卷核心逻辑：两份定长块文件 + 在线补写。

设计要点
- primary.bin / secondary.bin 各由 BLOCK_COUNT 个 BLOCK_SIZE 字节的定长块组成。
- 每个块维护一个单调递增的写入序号 seq；副盘是否追平看 pending 集合是否为空。
- 写入永远先落主盘并立即确认；副盘在线时由后台线程按块补写，
  补写速度可通过 delay_ms 调慢（慢写期间不持锁，主盘同一块仍可继续写入）。
- 副盘断开期间的写入只进主盘并记入 pending；重接后只补 pending 中的块。
- 补写中途再次断开会中断当前慢写等待，pending 原样保留，下次接入接着补。
- 只有副盘在线且 pending 为空（完全追平）时才允许从副盘读块。
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import Optional

BLOCK_COUNT = 16
BLOCK_SIZE = 64
MAX_LOGS = 300


class MirrorError(Exception):
    """业务错误，Flask 层统一转成 400。"""


class MirrorVolume:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.primary_path = os.path.join(data_dir, "primary.bin")
        self.secondary_path = os.path.join(data_dir, "secondary.bin")
        self.meta_path = os.path.join(data_dir, "meta.json")

        self._lock = threading.RLock()
        # 有新待补块 / 重接时唤醒工作线程
        self._wake = threading.Event()
        # 断开副盘时中断正在进行的慢写等待
        self._abort = threading.Event()
        self._stop = threading.Event()

        fresh = not (
            os.path.exists(self.primary_path)
            and os.path.exists(self.secondary_path)
            and os.path.exists(self.meta_path)
        )
        if fresh or os.path.getsize(self.primary_path) != BLOCK_COUNT * BLOCK_SIZE \
                or os.path.getsize(self.secondary_path) != BLOCK_COUNT * BLOCK_SIZE:
            self._format()
            self._log("初始化：两块盘已格式化为一致状态")
        else:
            self._load_meta()
            self._log("启动：加载已有镜像卷状态")

        self._worker = threading.Thread(target=self._sync_loop, name="resync", daemon=True)
        self._worker.start()
        if self._secondary_online and self._pending:
            self._wake.set()

    # ---------- 持久化 ----------

    def _format(self) -> None:
        with open(self.primary_path, "wb") as fp, open(self.secondary_path, "wb") as fs:
            for i in range(BLOCK_COUNT):
                payload = f"[init] block {i}".encode("utf-8")
                block = payload.ljust(BLOCK_SIZE, b"\x00")
                fp.write(block)
                fs.write(block)
        self._seqs = [0] * BLOCK_COUNT
        self._pending: set[int] = set()
        self._secondary_online = True
        self._delay_ms = 0
        self._current_block = -1
        self._logs: list[dict] = []
        self._persist_locked()

    def _persist_locked(self) -> None:
        meta = {
            "seqs": self._seqs,
            "pending": sorted(self._pending),
            "secondary_online": self._secondary_online,
            "delay_ms": self._delay_ms,
            "current_block": self._current_block,
            "logs": self._logs,
        }
        tmp = self.meta_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.meta_path)

    def _load_meta(self) -> None:
        with open(self.meta_path, encoding="utf-8") as f:
            meta = json.load(f)
        self._seqs = list(meta["seqs"])
        self._pending = set(meta.get("pending", []))
        self._secondary_online = bool(meta.get("secondary_online", True))
        self._delay_ms = int(meta.get("delay_ms", 0))
        self._current_block = int(meta.get("current_block", -1))
        self._logs = list(meta.get("logs", []))

    def _log(self, msg: str) -> None:
        with self._lock:
            self._logs.append({"t": time.strftime("%H:%M:%S"), "msg": msg})
            if len(self._logs) > MAX_LOGS:
                self._logs = self._logs[-MAX_LOGS:]
            self._persist_locked()

    # ---------- 块读写基础 ----------

    @staticmethod
    def _validate_index(index: int) -> None:
        if not isinstance(index, int) or index < 0 or index >= BLOCK_COUNT:
            raise MirrorError(f"块号必须在 0..{BLOCK_COUNT - 1} 之间")

    @staticmethod
    def _encode(data: str) -> bytes:
        if data is None:
            raise MirrorError("缺少 data 字段")
        raw = str(data).encode("utf-8")
        if len(raw) > BLOCK_SIZE:
            raise MirrorError(f"内容超过块大小 {BLOCK_SIZE} 字节（当前 {len(raw)} 字节）")
        return raw.ljust(BLOCK_SIZE, b"\x00")

    @staticmethod
    def _decode(raw: bytes) -> str:
        return raw.rstrip(b"\x00").decode("utf-8", errors="replace")

    def _read_file(self, path: str, index: int) -> bytes:
        with open(path, "rb") as f:
            f.seek(index * BLOCK_SIZE)
            raw = f.read(BLOCK_SIZE)
        if len(raw) != BLOCK_SIZE:
            raise MirrorError("块文件损坏：读取长度不足")
        return raw

    def _write_file(self, path: str, index: int, block: bytes) -> None:
        with open(path, "r+b") as f:
            f.seek(index * BLOCK_SIZE)
            f.write(block)
            f.flush()
            os.fsync(f.fileno())

    # ---------- 对外操作 ----------

    def write_primary(self, index: int, data: str) -> dict:
        """写主盘并立即确认；副盘补写由后台线程完成。"""
        self._validate_index(index)
        block = self._encode(data)
        with self._lock:
            self._write_file(self.primary_path, index, block)
            self._seqs[index] += 1
            seq = self._seqs[index]
            self._pending.add(index)
            self._persist_locked()
            online = self._secondary_online
        self._log(
            f"主盘确认写入块 {index}（序号 {seq}）：{self._preview(data)}"
            + ("" if online else "；副盘离线，仅记账待补")
        )
        self._wake.set()
        return {"index": index, "seq": seq, "confirmed_on": "primary"}

    def read_block(self, index: int, target: str) -> dict:
        self._validate_index(index)
        if target not in ("primary", "secondary"):
            raise MirrorError("target 只能是 primary 或 secondary")
        with self._lock:
            online = self._secondary_online
            pending = set(self._pending)
            if target == "secondary":
                if not online:
                    raise MirrorError("副盘已断开，无法读取")
                if pending:
                    raise MirrorError(
                        f"副盘尚未追平（还有 {len(pending)} 个待补块），拒绝读取"
                    )
                raw = self._read_file(self.secondary_path, index)
                source = "secondary"
            else:
                raw = self._read_file(self.primary_path, index)
                source = "primary"
            seq = self._seqs[index]
        return {"index": index, "source": source, "seq": seq, "data": self._decode(raw)}

    def disconnect_secondary(self) -> dict:
        with self._lock:
            if not self._secondary_online:
                raise MirrorError("副盘当前已是断开状态")
            self._secondary_online = False
            self._current_block = -1
            self._persist_locked()
        self._log("副盘已断开：主盘继续正常读写，漏写块计入待补集合")
        # 中断正在进行的慢写等待
        self._abort.set()
        self._wake.set()
        return {"secondary_online": False}

    def reconnect_secondary(self) -> dict:
        with self._lock:
            if self._secondary_online:
                raise MirrorError("副盘当前已在线")
            self._secondary_online = True
            self._persist_locked()
            n_pending = len(self._pending)
        self._log(
            f"副盘已重接：开始在线补写，待补 {n_pending} 块（只补漏写的块）"
        )
        self._abort.clear()
        self._wake.set()
        return {"secondary_online": True, "pending": n_pending}

    def set_delay(self, delay_ms: int) -> dict:
        if not isinstance(delay_ms, int) or delay_ms < 0 or delay_ms > 60000:
            raise MirrorError("delay_ms 必须是 0..60000 之间的整数（毫秒）")
        with self._lock:
            self._delay_ms = delay_ms
            self._persist_locked()
        self._log(f"补写速度调整：每块慢写 {delay_ms} ms")
        return {"delay_ms": delay_ms}

    def reset(self) -> dict:
        self._stop.set()
        self._abort.set()
        self._wake.set()
        self._worker.join(timeout=2)
        with self._lock:
            self._stop.clear()
            self._abort.clear()
            self._wake.clear()
            self._format()
            self._log("演练已重置：两盘恢复一致初始状态")
            self._worker = threading.Thread(target=self._sync_loop, name="resync", daemon=True)
            self._worker.start()
        return {"reset": True}

    def shutdown(self) -> None:
        self._stop.set()
        self._abort.set()
        self._wake.set()

    # ---------- 状态快照 ----------

    def state(self) -> dict:
        with self._lock:
            blocks = []
            for i in range(BLOCK_COUNT):
                p_raw = self._read_file(self.primary_path, i)
                if self._secondary_online:
                    s_raw = self._read_file(self.secondary_path, i)
                    secondary = self._decode(s_raw)
                else:
                    secondary = None
                blocks.append(
                    {
                        "index": i,
                        "seq": self._seqs[i],
                        "primary": self._decode(p_raw),
                        "secondary": secondary,
                        "pending": i in self._pending,
                        "syncing": i == self._current_block,
                    }
                )
            return {
                "block_count": BLOCK_COUNT,
                "block_size": BLOCK_SIZE,
                "secondary_online": self._secondary_online,
                "delay_ms": self._delay_ms,
                "current_block": self._current_block,
                "pending": sorted(self._pending),
                "caught_up": self._secondary_online and not self._pending,
                "blocks": blocks,
                "logs": list(self._logs[-80:]),
            }

    # ---------- 后台补写线程 ----------

    def _sync_loop(self) -> None:
        while not self._stop.is_set():
            # 空闲等待：重接、新写入、断开都会唤醒
            self._wake.wait(timeout=5.0)
            self._wake.clear()
            while not self._stop.is_set():
                with self._lock:
                    if not self._secondary_online or not self._pending:
                        self._current_block = -1
                        self._persist_locked()
                        break
                    index = min(self._pending)
                    self._current_block = index
                    seq_at_start = self._seqs[index]
                    delay = self._delay_ms / 1000.0
                    self._abort.clear()
                    self._persist_locked()

                # 慢写等待放在锁外：期间主盘同一块的新写入不受阻塞
                if delay > 0 and self._abort.wait(delay):
                    with self._lock:
                        self._current_block = -1
                        self._persist_locked()
                    self._log(f"块 {index} 补写中途被断开打断，保留待补状态")
                    break

                with self._lock:
                    if self._stop.is_set():
                        return
                    if not self._secondary_online:
                        self._current_block = -1
                        self._persist_locked()
                        break
                    if self._seqs[index] != seq_at_start:
                        # 慢写期间主盘又确认了同一块的新写入：保留 pending，下轮补最新内容
                        self._current_block = -1
                        self._persist_locked()
                        self._log(
                            f"块 {index} 在慢写期间收到更新的主盘写入，下一轮按最新内容补写"
                        )
                        continue
                    raw = self._read_file(self.primary_path, index)
                    self._write_file(self.secondary_path, index, raw)
                    self._pending.discard(index)
                    self._current_block = -1
                    self._persist_locked()
                self._log(f"副盘补写完成：块 {index}（序号 {seq_at_start}）")

    @staticmethod
    def _preview(data) -> str:
        text = str(data).replace("\n", "\\n")
        return text if len(text) <= 24 else text[:24] + "…"
