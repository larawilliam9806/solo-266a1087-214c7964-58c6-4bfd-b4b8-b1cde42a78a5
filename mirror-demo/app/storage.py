"""镜像卷核心逻辑：主盘写入合批 + 两份定长块文件 + 在线补写。

合批语义（值班演练重点）
- 密集到达的主盘写入先进队列，由单独的合批线程凑成一批提交：
  每批最多 MAX_BATCH_SIZE(=8) 笔；主盘空闲时最多等 BATCH_MAX_WAIT_MS(=80)
  毫秒凑批，凑批期间一满 8 笔立即提交。
- 一批内所有块只做一次主盘写、一次 flush+fsync —— “每批只同步一次主盘数据”。
- 同块写入按受理顺序依次编号（seq 单调递增），批次内最终内容取该块最后一笔。
- 等待同步期间不修改已提交数据：读块与副盘补写继续使用上一批已提交的内容/序号。
- 同步成功后，块内容、序号与新增待补记录在同一把锁内一并生效，再逐笔确认
  （每笔写请求各自的 Future 独立完成，网页可同时发出多笔并分别看到确认结果）。
- 批次落盘失败时整批报错：本批每一笔都收到同一个错误，卷继续提供原有内容和
  序号，既有副盘补写进度原样保留，后续写入仍可正常受理并提交。

副盘补写（沿用基线语义）
- primary.bin / secondary.bin 各由 BLOCK_COUNT 个 BLOCK_SIZE 字节的定长块组成。
- 副盘在线时由后台线程按块补写，补写速度可通过 delay_ms 调慢（等待不持锁）。
- 副盘断开期间只记账 pending；重接后只补 pending 中的块；中途断开可中断。
- 只有副盘在线且 pending 为空（完全追平）时才允许从副盘读块。
"""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Optional

BLOCK_COUNT = 16
BLOCK_SIZE = 64
MAX_BATCH_SIZE = 8
BATCH_MAX_WAIT_MS = 80
MAX_LOGS = 300
MAX_BATCH_HISTORY = 50


class MirrorError(Exception):
    """业务错误，Flask 层统一转成 400（批次落盘失败转 500）。"""

    def __init__(self, msg: str, status: int = 400):
        super().__init__(msg)
        self.status = status


@dataclass
class WriteReq:
    """一笔写请求：从受理、排队到批次确认的完整生命周期。"""

    req_id: int
    index: int
    data: str
    block: bytes
    event: threading.Event = field(default_factory=threading.Event)
    ok: bool = False
    seq: Optional[int] = None
    batch_id: Optional[int] = None
    error: Optional[str] = None
    enqueued_at: float = field(default_factory=time.time)


class MirrorVolume:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.primary_path = os.path.join(data_dir, "primary.bin")
        self.secondary_path = os.path.join(data_dir, "secondary.bin")
        self.meta_path = os.path.join(data_dir, "meta.json")

        # 状态锁：保护序号/pending/队列以外的全部已提交状态；fsync 在锁外。
        self._lock = threading.RLock()
        # 队列锁 + 条件变量：合批线程等待“首笔到达 / 满批 / 重置 / 关闭”。
        self._q_lock = threading.Lock()
        self._q_cond = threading.Condition(self._q_lock)
        # 有新待补块 / 重接时唤醒补写工作线程
        self._wake = threading.Event()
        # 断开副盘时中断正在进行的慢写等待
        self._abort = threading.Event()
        self._stop = threading.Event()
        # 换代标记：reset 后旧线程自动退出，旧请求全部失败而不是污染新卷
        self._generation = 0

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
            self._log("启动：加载已有镜像卷状态（合批器就绪）")

        # 仅在内存中、不持久化的运行态
        self._queue: list[WriteReq] = []
        self._next_req_id = 1
        self._next_batch_id = 1
        self._batch_history: list[dict] = []
        self._batcher_in_flight = False
        self._sync_total = 0
        self._fsync_total = 0

        self._batcher = threading.Thread(
            target=self._batcher_loop, name="batcher", daemon=True
        )
        self._worker = threading.Thread(
            target=self._sync_loop, args=(self._generation,), name="resync",
            daemon=True,
        )
        self._batcher.start()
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
        self._primary_delay_ms = 0
        self._fail_next_flush = False
        self._current_block = -1
        self._logs: list[dict] = []
        self._persist_locked()

    def _persist_locked(self) -> None:
        meta = {
            "seqs": self._seqs,
            "pending": sorted(self._pending),
            "secondary_online": self._secondary_online,
            "delay_ms": self._delay_ms,
            "primary_delay_ms": self._primary_delay_ms,
            "fail_next_flush": self._fail_next_flush,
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
        self._primary_delay_ms = int(meta.get("primary_delay_ms", 0))
        self._fail_next_flush = bool(meta.get("fail_next_flush", False))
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

    # ---------- 对外操作：写入（合批受理） ----------

    def submit_write(self, index: int, data: str) -> dict:
        """受理一笔主盘写入：入队后阻塞，直到所在批次同步完成再逐笔确认。"""
        self._validate_index(index)
        block = self._encode(data)
        with self._q_cond:
            if self._stop.is_set():
                raise MirrorError("卷正在关闭，暂不受理新写入", status=503)
            req = WriteReq(
                req_id=self._next_req_id,
                index=index,
                data=str(data),
                block=block,
            )
            self._next_req_id += 1
            self._queue.append(req)
            # 入队即唤醒：空闲线程立即开始 80ms 凑批窗口；
            # 若本笔使队列满 8 笔，窗口循环条件随即不成立、满批立即提交。
            self._q_cond.notify_all()

        req.event.wait()
        if not req.ok:
            raise MirrorError(req.error or "批次落盘失败，整批未生效", status=500)
        return {
            "index": req.index,
            "seq": req.seq,
            "batch_id": req.batch_id,
            "req_id": req.req_id,
            "confirmed_on": "primary",
        }

    # ---------- 合批线程 ----------

    def _batcher_loop(self) -> None:
        gen = self._generation
        while not self._stop.is_set() and self._generation == gen:
            with self._q_cond:
                while (not self._queue or self._generation != gen) and not self._stop.is_set():
                    self._q_cond.wait(timeout=1.0)
                if self._stop.is_set() or self._generation != gen:
                    return
                # 首笔到达后开始凑批：最多等 80ms，期间满 8 笔立即提交
                deadline = time.monotonic() + BATCH_MAX_WAIT_MS / 1000.0
                while len(self._queue) < MAX_BATCH_SIZE and not self._stop.is_set() \
                        and self._generation == gen:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self._q_cond.wait(timeout=remaining)
                if self._stop.is_set() or self._generation != gen:
                    return
                batch = self._queue
                self._queue = []
                self._batcher_in_flight = True
            try:
                self._flush_batch(batch, gen)
            except Exception as exc:  # 兜底：任何意外都整批报错，线程不静默退出
                self._log(f"批次处理异常，整批失败：{exc!r}")
                for req in batch:
                    if not req.event.is_set():
                        req.error = f"批次处理异常，整批未生效：{exc!r}"
                        req.event.set()
            finally:
                with self._q_cond:
                    if self._generation == gen:
                        self._batcher_in_flight = False

    def _flush_batch(self, reqs: list[WriteReq], gen: int) -> None:
        batch_id = self._next_batch_id
        self._next_batch_id += 1
        started = time.time()
        size = len(reqs)

        # 同块多写按受理顺序编号：先在锁内基于当前已提交序号算出每笔序号，
        # 块最终内容直接取该块最后一笔（last-write-wins）。
        with self._lock:
            block_order: list[int] = []
            per_block: dict[int, list[WriteReq]] = {}
            for req in reqs:
                if req.index not in per_block:
                    per_block[req.index] = []
                    block_order.append(req.index)
                per_block[req.index].append(req)

            plan: list[tuple[int, bytes, int]] = []
            assignments: list[tuple[WriteReq, int]] = []
            for index in block_order:
                group = per_block[index]
                base_seq = self._seqs[index]
                for offset, req in enumerate(group, start=1):
                    assignments.append((req, base_seq + offset))
                plan.append((index, group[-1].block, base_seq + len(group)))

        # 主盘慢同步在锁外模拟：等待期间读块/副盘补写仍用旧的已提交数据。
        delay_s = self._primary_delay_ms / 1000.0
        if delay_s > 0:
            time.sleep(delay_s)

        # 慢同步期间可能发生 reset/关闭：换代后本批作废，绝不污染新卷。
        if self._generation != gen or self._stop.is_set():
            for req in reqs:
                req.error = "卷已重置或关闭，本批未提交"
                req.event.set()
            return

        fail = self._fail_next_flush
        try:
            if fail:
                # 演练用故障注入：模拟本批主盘同步失败，不触碰块文件。
                with self._lock:
                    self._fail_next_flush = False
                    self._persist_locked()
                raise OSError("模拟主盘同步失败（故障注入）")

            # 整批一次打开、一次 fsync：每批只同步一次主盘数据。
            with open(self.primary_path, "r+b") as f:
                for index, block, _new_seq in plan:
                    f.seek(index * BLOCK_SIZE)
                    f.write(block)
                f.flush()
                os.fsync(f.fileno())
        except OSError as exc:
            elapsed_ms = int((time.time() - started) * 1000)
            self._record_batch(
                batch_id, size, len(plan), elapsed_ms, ok=False, error=str(exc)
            )
            self._log(
                f"批次 #{batch_id} 落盘失败（{size} 笔 / {len(plan)} 块）："
                f"整批报错，卷内容、序号与补写进度保持不变"
            )
            for req in reqs:
                req.error = f"批次 #{batch_id} 主盘同步失败，整批未生效：{exc}"
                req.event.set()
            return

        # 同步成功：内容、序号、新增待补记录一并生效，再逐笔确认。
        with self._lock:
            new_pending = []
            for index, _block, new_seq in plan:
                self._seqs[index] = new_seq
                if index not in self._pending:
                    self._pending.add(index)
                    new_pending.append(index)
            self._persist_locked()
            elapsed_ms = int((time.time() - started) * 1000)
            self._sync_total += 1
            self._fsync_total += 1
            for req, seq in assignments:
                req.ok = True
                req.seq = seq
                req.batch_id = batch_id
            self._record_batch(
                batch_id,
                size,
                len(plan),
                elapsed_ms,
                ok=True,
                new_pending=sorted(new_pending),
            )

        for req, _seq in assignments:
            req.event.set()

        targets = ", ".join(f"块 {i}" for i in block_order)
        self._log(
            f"批次 #{batch_id} 同步成功：{size} 笔合并为 {len(plan)} 个块（{targets}），"
            f"主盘 fsync 1 次，耗时 {elapsed_ms} ms，已逐笔确认"
        )
        self._wake.set()

    def _record_batch(self, batch_id: int, size: int, blocks: int,
                      elapsed_ms: int, ok: bool, error: str = "",
                      new_pending: Optional[list[int]] = None) -> None:
        with self._lock:
            self._batch_history.append(
                {
                    "batch_id": batch_id,
                    "size": size,
                    "blocks": blocks,
                    "elapsed_ms": elapsed_ms,
                    "ok": ok,
                    "error": error,
                    "new_pending": new_pending or [],
                    "at": time.strftime("%H:%M:%S"),
                }
            )
            if len(self._batch_history) > MAX_BATCH_HISTORY:
                self._batch_history = self._batch_history[-MAX_BATCH_HISTORY:]

    # ---------- 对外操作：读 / 盘路控制 ----------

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
        self._log("副盘已断开：主盘继续正常读写与合批，漏写块计入待补集合")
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
        """副盘补写每块延迟。"""
        if not isinstance(delay_ms, int) or delay_ms < 0 or delay_ms > 60000:
            raise MirrorError("delay_ms 必须是 0..60000 之间的整数（毫秒）")
        with self._lock:
            self._delay_ms = delay_ms
            self._persist_locked()
        self._log(f"副盘补写速度调整：每块慢写 {delay_ms} ms")
        return {"delay_ms": delay_ms}

    def set_primary_delay(self, delay_ms: int) -> dict:
        """主盘每批同步延迟：值班员用来调慢主盘，观察凑批与等待期间的读。"""
        if not isinstance(delay_ms, int) or delay_ms < 0 or delay_ms > 60000:
            raise MirrorError("delay_ms 必须是 0..60000 之间的整数（毫秒）")
        with self._lock:
            self._primary_delay_ms = delay_ms
            self._persist_locked()
        self._log(f"主盘同步速度调整：每批慢写 {delay_ms} ms")
        return {"primary_delay_ms": delay_ms}

    def arm_fail_next(self) -> dict:
        """安排下一批主盘同步失败（一次性故障注入）。"""
        with self._lock:
            self._fail_next_flush = True
            self._persist_locked()
        self._log("故障注入已开启：下一批主盘同步将失败（整批回滚语义）")
        return {"fail_next_flush": True}

    def reset(self) -> dict:
        # 1. 换代并让旧合批/补写线程退出，排空并拒绝旧请求
        self._stop.set()
        self._abort.set()
        with self._q_cond:
            old_queue = self._queue
            self._queue = []
            self._generation += 1
            self._q_cond.notify_all()
        self._wake.set()
        for req in old_queue:
            req.error = "演练已重置，排队中的请求被取消"
            req.event.set()
        self._batcher.join(timeout=2)
        self._worker.join(timeout=2)

        with self._lock:
            self._stop.clear()
            self._abort.clear()
            self._wake.clear()
            self._format()
            self._queue = []
            self._next_req_id = 1
            self._next_batch_id = 1
            self._batch_history = []
            self._batcher_in_flight = False
            self._sync_total = 0
            self._fsync_total = 0
            self._log("演练已重置：两盘恢复一致初始状态，合批器重新就绪")

        self._batcher = threading.Thread(
            target=self._batcher_loop, name="batcher", daemon=True
        )
        self._worker = threading.Thread(
            target=self._sync_loop, args=(self._generation,), name="resync",
            daemon=True,
        )
        self._batcher.start()
        self._worker.start()
        return {"reset": True}

    def shutdown(self) -> None:
        self._stop.set()
        self._abort.set()
        with self._q_cond:
            self._q_cond.notify_all()
        self._wake.set()

    # ---------- 状态快照 ----------

    def state(self) -> dict:
        with self._q_cond:
            queue_size = len(self._queue)
            in_flight = self._batcher_in_flight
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
                "max_batch_size": MAX_BATCH_SIZE,
                "batch_max_wait_ms": BATCH_MAX_WAIT_MS,
                "secondary_online": self._secondary_online,
                "delay_ms": self._delay_ms,
                "primary_delay_ms": self._primary_delay_ms,
                "fail_next_flush": self._fail_next_flush,
                "current_block": self._current_block,
                "pending": sorted(self._pending),
                "caught_up": self._secondary_online and not self._pending,
                "queue_size": queue_size,
                "batcher_in_flight": in_flight,
                "sync_total": self._sync_total,
                "fsync_total": self._fsync_total,
                "batch_history": list(reversed(self._batch_history)),
                "blocks": blocks,
                "logs": list(self._logs[-80:]),
            }

    # ---------- 后台补写线程 ----------

    def _sync_loop(self, gen: int) -> None:
        while not self._stop.is_set() and self._generation == gen:
            # 空闲等待：重接、新批次、断开都会唤醒
            self._wake.wait(timeout=5.0)
            self._wake.clear()
            while not self._stop.is_set() and self._generation == gen:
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

                # 慢写等待放在锁外：期间主盘新批次仍可合批提交
                if delay > 0 and self._abort.wait(delay):
                    with self._lock:
                        self._current_block = -1
                        self._persist_locked()
                    self._log(f"块 {index} 补写中途被断开打断，保留待补状态")
                    break

                with self._lock:
                    if self._stop.is_set() or self._generation != gen:
                        return
                    if not self._secondary_online:
                        self._current_block = -1
                        self._persist_locked()
                        break
                    if self._seqs[index] != seq_at_start:
                        # 慢写期间主盘又提交了同块新批次：保留 pending，下轮补最新内容
                        self._current_block = -1
                        self._persist_locked()
                        self._log(
                            f"块 {index} 在慢写期间收到更新的主盘批次，下一轮按最新内容补写"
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
