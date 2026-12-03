"""PTPv2 双步透明时钟演练引擎。

数据流(每条出口路径独立):

    外部 GM / /api/drill 注入
        -> UDP ingress:3190 (Sync / Follow_Up)
        -> PairManager: 按 (domain, sourceClockId, sourcePort, sequenceId) 配对
           Follow_Up 可先到(缓存等待 Sync); 超时记 missing
        -> 每路 PathWorker 独立 FIFO 队列:
             Sync   到达即排队, 真正 sendto 前打时间戳 => 驻留 = 出口发送时刻 - 入站时刻
             Follow 排在同路 Sync 之后, 发送前把本路驻留(ns*65536)加到 correctionField
        -> UDP 出口 -> 本进程内置下游观测口 :3301(A) / :3302(B) 实收留档

一路 hold 时只有该路 worker 停在闸门上, 另一路队列照常 drain。
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
import socket
from dataclasses import dataclass, field
from typing import Any, Optional

from .config import Settings, PathConfig
from .ptp import (
    CORRECTION_SCALE,
    MSG_FOLLOW_UP,
    MSG_SYNC,
    PtpError,
    build_follow_up,
    build_sync,
    clock_id_from_hex,
    parse_message,
    patch_correction,
)
from .store import PairRecord, Store, perf_now, wall_now

DEFAULT_CLOCK_ID = b"\x02\x00\x00\xff\xfe\x00\x00\x01"

# 集中登记缺帧时, 每处理多少对就让出一次事件循环(值班员可查状态, 两路照常转发)
_SWEEP_YIELD_EVERY = 64


@dataclass
class OutItem:
    kind: str  # "sync" | "follow"
    key_str: str
    frame: bytes
    base_correction_raw: Optional[int] = None
    note: Optional[str] = None


@dataclass
class PathRuntime:
    cfg: PathConfig
    queue: asyncio.Queue[OutItem] = field(default_factory=asyncio.Queue)
    gate: asyncio.Event = field(default_factory=asyncio.Event)
    held: bool = False
    delay_ms: float = 0.0
    sync_sent: int = 0
    follow_sent: int = 0
    errors: int = 0
    last_residence_ns: Optional[int] = None
    last_sync_wall: Optional[str] = None
    sink_transport: Optional[asyncio.DatagramTransport] = None
    egress_transport: Optional[asyncio.DatagramTransport] = None
    sink_actual_port: Optional[int] = None
    target_addr: Optional[tuple[str, int]] = None
    worker_task: Optional[asyncio.Task] = None

    def __post_init__(self) -> None:
        self.gate.set()  # 默认放行

    def status_dict(self) -> dict[str, Any]:
        return {
            "path_id": self.cfg.path_id,
            "label": self.cfg.label,
            "target_host": self.cfg.target_host,
            "target_port": self.cfg.target_port,
            "sink_port": self.sink_actual_port or self.cfg.sink_bind_port,
            "held": self.held,
            "delay_ms": self.delay_ms,
            "queue_depth": self.queue.qsize(),
            "sync_sent": self.sync_sent,
            "follow_sent": self.follow_sent,
            "egress_errors": self.errors,
            "last_residence_ns": self.last_residence_ns,
            "last_residence_ms": (
                round(self.last_residence_ns / 1e6, 6) if self.last_residence_ns is not None else None
            ),
            "last_sync_wall": self.last_sync_wall,
        }


class _IngressProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: "TransparentClock"):
        self.engine = engine

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.engine.on_ingress_datagram(data, addr)

    def error_received(self, exc: Exception) -> None:
        self.engine.store.add_event("udp-error", f"入站 UDP 错误: {exc}")


class _SinkProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: "TransparentClock", path_id: str):
        self.engine = engine
        self.path_id = path_id

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.engine.on_sink_datagram(self.path_id, data, addr)

    def error_received(self, exc: Exception) -> None:
        self.engine.store.add_event("udp-error", f"{self.path_id} 观测口 UDP 错误: {exc}")


class _EgressProtocol(asyncio.DatagramProtocol):
    def __init__(self, engine: "TransparentClock", rt: Optional[PathRuntime] = None):
        self.engine = engine
        self.rt = rt

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        if self.rt is not None:
            self.rt.egress_transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        # 出口是单向发送, 正常不应收到回包; 收到只记录, 不影响转发
        self.engine.store.add_event(
            "egress-return",
            f"{self.rt.cfg.path_id if self.rt else 'inject'} 出口收到意外回包 {len(data)} 字节",
            peer=str(addr),
        )

    def error_received(self, exc: Exception) -> None:
        if self.rt is not None:
            self.rt.errors += 1
            self.engine.store.stats["egress_errors"] += 1
            self.engine.store.add_event(
                "egress-error", f"{self.rt.cfg.path_id} 出口 UDP 错误: {exc}"
            )


class TransparentClock:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.store = Store(settings)
        self.paths: dict[str, PathRuntime] = {pc.path_id: PathRuntime(pc) for pc in settings.paths}
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ingress_transport: Optional[asyncio.DatagramTransport] = None
        self._inject_transport: Optional[asyncio.DatagramTransport] = None
        self._ingress_addr: Optional[tuple[str, int]] = None
        self._stop_event: Optional[asyncio.Event] = None
        # ---- 配对计时器(共享扫描器): 全引擎只有 1 个计时任务 + 至多 1 个定时回调 ----
        # 替代旧实现"每待配对记录一个 asyncio 看门狗任务", 缺帧压测(成批只发
        # Sync/Follow_Up)时计时开销不再随待配对数线性增长。
        # 截止时刻按首帧入站时的配置快照: deadline = 首帧perf_ns + pair_timeout_s。
        self._timer_heap: list[tuple[int, int, str, int]] = []  # (deadline_ns, tie, key, gen)
        self._timer_tie = itertools.count()
        self._timer_task: Optional[asyncio.Task] = None
        self._timer_event: Optional[asyncio.Event] = None
        self._wake_handle: Optional[asyncio.TimerHandle] = None
        self._sleep_anchor_ns: Optional[int] = None  # 扫描器当前睡眠对应的最早截止
        self._timer_live = 0          # 存活(未配齐/未登记/未移除)的待配对窗口数
        self._timer_wakeups = 0       # 扫描器唤醒次数
        self._timer_batches = 0       # 到期批次数
        self._timer_merged_batches = 0  # 含 >=2 对的合并批次数
        self._timer_last_batch_size = 0
        self._timer_max_batch_size = 0
        self._timer_registered = 0    # 扫描器累计登记的缺帧数
        self._timer_max_lag_ns = 0    # 最长登记滞后(登记时刻 - 截止时刻)
        self.store.on_pair_removed = self._on_pair_removed

    # ------------------------------------------------------------------ life
    @staticmethod
    def _tune_udp_buffer(sock: Any, nbytes: int = 4 * 1024 * 1024) -> None:
        """加大 UDP 收包缓冲: 缺帧压测的瞬时洪峰下, 入站口/观测口尽量不丢包。"""
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, nbytes)
        except (OSError, AttributeError):
            pass

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()

        # 1) 入站 UDP
        self._ingress_transport, _ = await self._loop.create_datagram_endpoint(
            lambda: _IngressProtocol(self),
            local_addr=(self.settings.ingress_bind, self.settings.ingress_port),
        )
        ingress_sock = self._ingress_transport.get_extra_info("socket")
        if ingress_sock is not None:
            self._tune_udp_buffer(ingress_sock)
        ingress_actual = ingress_sock.getsockname()[1] if ingress_sock else self.settings.ingress_port
        self._ingress_addr = (self.settings.ingress_target_host, ingress_actual)

        # 2) 每路内置下游观测 sink + 出口 transport
        for rt in self.paths.values():
            # sink_bind_port=0 时由内核分配临时端口(单元测试使用); 生产默认 3301/3302
            sink_transport, _ = await self._loop.create_datagram_endpoint(
                lambda rt=rt: _SinkProtocol(self, rt.cfg.path_id),
                local_addr=("0.0.0.0", rt.cfg.sink_bind_port),
            )
            rt.sink_transport = sink_transport
            sock = sink_transport.get_extra_info("socket")
            if sock is not None:
                self._tune_udp_buffer(sock)
            rt.sink_actual_port = sock.getsockname()[1] if sock else rt.cfg.sink_bind_port

            target_port = rt.cfg.target_port or rt.sink_actual_port or 0
            resolved = await self._resolve(rt.cfg.target_host, target_port)
            rt.target_addr = resolved
            egress_transport, _ = await self._loop.create_datagram_endpoint(
                lambda rt=rt: _EgressProtocol(self, rt), family=socket.AF_INET
            )
            rt.egress_transport = egress_transport

        # 3) 演练注入用客户端 socket(向入站口发包, 走真实 UDP 回环)
        self._inject_transport, _ = await self._loop.create_datagram_endpoint(
            lambda: _EgressProtocol(self, None), family=socket.AF_INET
        )

        # 4) 每路一个 FIFO worker
        for rt in self.paths.values():
            rt.worker_task = self._loop.create_task(self._path_worker(rt), name=f"worker-{rt.cfg.path_id}")

        # 5) 唯一的配对计时任务: 扫描截止堆, 批量登记到期缺帧
        self._timer_event = asyncio.Event()
        self._timer_task = self._loop.create_task(self._pair_timer_loop(), name="pair-timer")

        self.store.add_event(
            "engine-started",
            "PTPv2 双步透明时钟引擎已启动",
            ingress=f"{self.settings.ingress_bind}:{ingress_actual}/udp",
            paths={pid: rt.status_dict() for pid, rt in self.paths.items()},
            pair_timeout_s=self.settings.pair_timeout_s,
            timeout_action=self.settings.timeout_action,
            pair_timer=f"共享扫描器(任务+回调<=2), 合并窗口 {self.settings.pair_timer_merge_ms:.0f}ms",
        )

    async def stop(self) -> None:
        if self._timer_task is not None:
            self._timer_task.cancel()
        if self._wake_handle is not None:
            self._wake_handle.cancel()
            self._wake_handle = None
        if self._timer_task is not None:
            try:
                await self._timer_task
            except (asyncio.CancelledError, Exception):
                pass
            self._timer_task = None
        for rt in self.paths.values():
            if rt.worker_task is not None:
                rt.worker_task.cancel()
        for rt in self.paths.values():
            if rt.worker_task is not None:
                try:
                    await rt.worker_task
                except (asyncio.CancelledError, Exception):
                    pass
            if rt.egress_transport is not None:
                rt.egress_transport.close()
            if rt.sink_transport is not None:
                rt.sink_transport.close()
        if self._ingress_transport is not None:
            self._ingress_transport.close()
        if self._inject_transport is not None:
            self._inject_transport.close()
        self.store.audit.close()

    async def _resolve(self, host: str, port: int) -> tuple[str, int]:
        assert self._loop is not None
        try:
            infos = await self._loop.getaddrinfo(host, port, type=socket.SOCK_DGRAM)
            for family, _type, _proto, _canon, sockaddr in infos:
                if family == socket.AF_INET:
                    return (sockaddr[0], port)
            return (infos[0][4][0], port)
        except Exception:
            return (host, port)

    # ------------------------------------------------------------- controls
    def set_held(self, path_id: str, held: bool) -> PathRuntime:
        rt = self._require_path(path_id)
        rt.held = held
        if held:
            rt.gate.clear()
        else:
            rt.gate.set()
        self.store.add_event(
            "path-hold" if held else "path-resume",
            f"{rt.cfg.label}({'%s' % path_id}) 出口已{'暂缓(队列积压)' if held else '恢复转发'}",
            path_id=path_id,
            queue_depth=rt.queue.qsize(),
        )
        return rt

    def set_delay_ms(self, path_id: str, delay_ms: float) -> PathRuntime:
        rt = self._require_path(path_id)
        rt.delay_ms = max(0.0, float(delay_ms))
        self.store.add_event(
            "path-delay",
            f"{rt.cfg.label}({path_id}) 单口转发延迟设为 {rt.delay_ms:.3f} ms(计入驻留)",
            path_id=path_id,
            delay_ms=rt.delay_ms,
        )
        return rt

    def update_pair_timeout(self, timeout_s: float) -> float:
        self.settings.pair_timeout_s = max(0.1, float(timeout_s))  # type: ignore[misc]
        self.store.settings = self.settings
        self.store.add_event("config", f"配对超时改为 {self.settings.pair_timeout_s:.2f}s(对新配对生效)")
        return self.settings.pair_timeout_s

    def reset_runtime(self) -> None:
        for rt in self.paths.values():
            while True:
                try:
                    rt.queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
            rt.sync_sent = 0
            rt.follow_sent = 0
            rt.errors = 0
            rt.last_residence_ns = None
            rt.last_sync_wall = None
            # 注意: held/delay 属于演练控制, 不在 reset 中清除
        self.store.reset()  # 逐记录触发 on_pair_removed 释放计时状态
        # 清空截止堆与计时统计; 同号报文此后按新一轮截止时刻处理
        self._timer_heap.clear()
        self._timer_live = 0
        self._timer_wakeups = 0
        self._timer_batches = 0
        self._timer_merged_batches = 0
        self._timer_last_batch_size = 0
        self._timer_max_batch_size = 0
        self._timer_registered = 0
        self._timer_max_lag_ns = 0
        if self._timer_event is not None:
            self._timer_event.set()  # 唤醒扫描器按空堆重新待命

    def _require_path(self, path_id: str) -> PathRuntime:
        rt = self.paths.get(path_id)
        if rt is None:
            raise KeyError(f"unknown path: {path_id}")
        return rt

    # ------------------------------------------------------------ ingress
    def on_ingress_datagram(self, data: bytes, addr: tuple) -> None:
        recv_ns = perf_now()
        try:
            msg = parse_message(data)
        except PtpError as exc:
            self.store.stats["parse_errors"] += 1
            self.store.add_event("parse-error", f"入站 PTP 解析失败: {exc}", peer=f"{addr[0]}:{addr[1]}", length=len(data))
            return
        self._handle_message(msg, recv_ns)

    def on_sink_datagram(self, path_id: str, data: bytes, addr: tuple) -> None:
        try:
            msg = parse_message(data)
        except PtpError as exc:
            self.store.add_event(
                "sink-parse-error", f"{path_id} 观测口收到非 PTP 帧: {exc}", peer=f"{addr[0]}:{addr[1]}", length=len(data)
            )
            return
        cap = self.store.add_capture(path_id, msg)
        self.store.add_event(
            "sink-received",
            f"{path_id} 下游实收 {msg.message_type} seq={msg.sequence_id} "
            f"correction={msg.correction_ns:.3f}ns",
            path_id=path_id,
            sequence_id=msg.sequence_id,
            correction_ns=round(msg.correction_ns, 6),
            capture_seq=cap.seq_no,
        )

    # ------------------------------------------------------------ pair timer
    # 配对计时: 全引擎共用一个扫描器任务(_pair_timer_loop) + 至多一个
    # loop.call_later 定时回调, 合计最多 2 个计时对象, 与待配对数量无关。
    # 截止时刻在首帧入站时按当时配置快照并入最小堆; 截止相差不超过
    # pair_timer_merge_ms(默认 20ms)的超时合并为一批登记, 每对仍按原
    # 超时规则各处理一次。

    @property
    def _merge_window_ns(self) -> int:
        return int(self.settings.pair_timer_merge_ms * 1e6)

    def _register_window(self, rec: PairRecord, recv_ns: int) -> None:
        """首帧入站: 按当前配置快照截止时刻并登记到共享截止堆。"""
        self._release_timer(rec)  # 重复首帧等重登记场景, 先释放旧窗口
        rec.timeout_s = self.settings.pair_timeout_s
        rec.timer_gen += 1
        rec.deadline_perf_ns = recv_ns + int(rec.timeout_s * 1_000_000_000)
        self._timer_live += 1
        heapq.heappush(
            self._timer_heap,
            (rec.deadline_perf_ns, next(self._timer_tie), str(rec.key), rec.timer_gen),
        )
        # 仅当新截止早于扫描器当前睡眠锚点(或扫描器空闲)时才戳醒重排,
        # 压测下成批相同截止只戳一次, 避免每次登记都唤醒。
        anchor = self._sleep_anchor_ns
        if self._timer_event is not None and (anchor is None or rec.deadline_perf_ns < anchor):
            self._timer_event.set()

    def _release_timer(self, rec: PairRecord) -> None:
        """配齐/移除即释放计时状态; 堆中残留登记由扫描器惰性清理。"""
        if rec.deadline_perf_ns is not None:
            rec.deadline_perf_ns = None
            rec.timer_gen += 1
            self._timer_live -= 1

    def _on_pair_removed(self, rec: PairRecord) -> None:
        self._release_timer(rec)

    def _timer_entry_live(self, entry: tuple[int, int, str, int]) -> bool:
        deadline, _tie, key_str, gen = entry
        rec = self.store.pairs.get(key_str)
        return (
            rec is not None
            and rec.timer_gen == gen
            and rec.deadline_perf_ns is not None
            and rec.deadline_perf_ns == deadline
        )

    def _prune_timer_top(self) -> None:
        while self._timer_heap and not self._timer_entry_live(self._timer_heap[0]):
            heapq.heappop(self._timer_heap)

    def _second_live_deadline(self) -> Optional[int]:
        """次早存活截止(用于 20ms 合并判断); 调用前堆顶已 prune。"""
        if not self._timer_heap:
            return None
        top = heapq.heappop(self._timer_heap)
        self._prune_timer_top()
        second = self._timer_heap[0][0] if self._timer_heap else None
        heapq.heappush(self._timer_heap, top)
        return second

    async def _pair_timer_loop(self) -> None:
        """唯一的配对计时任务: 睡到最近截止时刻, 批量登记到期缺帧。"""
        assert self._timer_event is not None
        while True:
            try:
                await self._timer_loop_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 单点任务必须有异常韧性, 一次异常不拖垮配对计时
                self.store.add_event("pair-timer-error", f"配对计时器一轮异常(已吞没): {exc!r}")
                await asyncio.sleep(0.05)

    async def _timer_loop_once(self) -> None:
        while True:
            self._prune_timer_top()
            now = perf_now()
            anchor = self._timer_heap[0][0] if self._timer_heap else None
            if anchor is not None and anchor <= now:
                await self._sweep_expired(now)
                continue
            wake_at: Optional[int] = None
            if anchor is not None:
                wake_at = anchor
                second = self._second_live_deadline()
                if second is not None and second <= anchor + self._merge_window_ns:
                    # 与次早截止相差 <= 合并窗口: 醒在窗口末尾, 两条截止一批登记
                    wake_at = anchor + self._merge_window_ns
            # 先清事件再公布睡眠锚点, 与 _register_window 的戳醒构成无丢失唤醒:
            # 登记先 push 堆再 set 事件; 本段到 await 之间不发生让渡。
            self._timer_event.clear()
            self._sleep_anchor_ns = anchor
            try:
                if wake_at is None:
                    await self._timer_event.wait()
                else:
                    self._wake_handle = self._loop.call_later(
                        max(0.0, (wake_at - now) / 1e9), self._timer_event.set
                    )
                    try:
                        await self._timer_event.wait()
                    finally:
                        if self._wake_handle is not None:
                            self._wake_handle.cancel()
                            self._wake_handle = None
                self._timer_wakeups += 1
            finally:
                self._sleep_anchor_ns = None

    async def _sweep_expired(self, now_ns: int) -> None:
        """把当前已到期的存活登记收成一批, 逐对按原超时规则登记缺帧。"""
        batch: list[PairRecord] = []
        while self._timer_heap and self._timer_heap[0][0] <= now_ns:
            deadline, _tie, key_str, gen = heapq.heappop(self._timer_heap)
            rec = self.store.pairs.get(key_str)
            if (
                rec is None
                or rec.timer_gen != gen
                or rec.deadline_perf_ns is None
                or rec.deadline_perf_ns != deadline
            ):
                continue  # 失效登记(已配齐/重置/驱逐), 丢弃
            batch.append(rec)
        if not batch:
            return
        self._timer_batches += 1
        self._timer_last_batch_size = len(batch)
        if len(batch) > self._timer_max_batch_size:
            self._timer_max_batch_size = len(batch)
        if len(batch) > 1:
            self._timer_merged_batches += 1
        for idx, rec in enumerate(batch):
            self._register_timeout(rec)
            if (idx + 1) % _SWEEP_YIELD_EVERY == 0 and idx + 1 < len(batch):
                # 集中登记时让出事件循环: 值班员可查状态, 两路照常转发;
                # 让渡期间按时到达的次帧仍可配齐(该对计时状态已释放, 登记时跳过)。
                await asyncio.sleep(0)

    def _register_timeout(self, rec: PairRecord) -> None:
        """登记一对缺帧(原看门狗规则); 每对只处理一次。"""
        if rec.deadline_perf_ns is None:
            return  # 已配齐/已释放, 不重复登记
        deadline = rec.deadline_perf_ns
        self._release_timer(rec)  # 先释放计时状态(置 None + gen+1), 保证只登记一次
        if rec.status not in ("awaiting-follow", "awaiting-sync"):
            return
        lag_ns = perf_now() - deadline
        if lag_ns > self._timer_max_lag_ns:
            self._timer_max_lag_ns = lag_ns
        timeout_s = rec.timeout_s
        key_str = str(rec.key)
        if rec.sync_ingress_perf_ns is not None and rec.follow_ingress_perf_ns is None:
            rec.status = "timeout"
            rec.missing = "follow"
            message = f"配对超时({timeout_s:.2f}s): {key_str} 只收到 Sync, 缺失 Follow_Up"
            for pr in rec.paths.values():
                if pr.follow_forwarded is False and pr.follow_egress_perf_ns is None:
                    pr.note = "配对超时: Follow_Up 缺失, 本路无 Follow_Up 发出"
        elif rec.follow_ingress_perf_ns is not None and rec.sync_ingress_perf_ns is None:
            rec.status = "timeout"
            rec.missing = "sync"
            message = f"配对超时({timeout_s:.2f}s): {key_str} 只收到 Follow_Up(可能先到), 缺失 Sync"
            if self.settings.timeout_action == "forward-raw" and rec.follow_msg is not None:
                for rt in self.paths.values():
                    self._enqueue(
                        rt,
                        OutItem(
                            "follow", key_str, rec.follow_msg.raw,
                            base_correction_raw=rec.follow_msg.correction_raw,
                            note="timeout-forward-raw",
                        ),
                    )
                for pr in rec.paths.values():
                    pr.note = "配对超时: 按配置原样转发 Follow_Up(未加驻留)"
            else:
                for pr in rec.paths.values():
                    pr.note = "配对超时: 缺失 Sync, Follow_Up 缓存丢弃(无法计算驻留修正)"
        else:
            rec.status = "timeout"
            rec.missing = "unknown"
            message = f"配对超时({timeout_s:.2f}s): {key_str} 状态异常"
        self.store.stats["timeout"] += 1
        self._timer_registered += 1
        self.store.add_event("pair-timeout", message, key=key_str, missing=rec.missing,
                             action=self.settings.timeout_action,
                             register_lag_ms=round(lag_ns / 1e6, 3))

    def timer_status_dict(self) -> dict[str, Any]:
        """/api/stats 用: 实际计时任务与回调总数、唤醒次数、最长登记滞后。"""
        tasks = 1 if (self._timer_task is not None and not self._timer_task.done()) else 0
        callbacks = 1 if self._wake_handle is not None else 0
        return {
            "design": "共享扫描器: 1 个计时任务 + 至多 1 个定时回调(与待配对数无关)",
            "timer_tasks": tasks,
            "timer_callbacks": callbacks,
            "timer_objects_total": tasks + callbacks,
            "timer_objects_budget": 2,
            "pending_windows": self._timer_live,
            "heap_entries": len(self._timer_heap),
            "wakeups": self._timer_wakeups,
            "sweep_batches": self._timer_batches,
            "merged_batches": self._timer_merged_batches,
            "last_batch_size": self._timer_last_batch_size,
            "max_batch_size": self._timer_max_batch_size,
            "timeouts_registered": self._timer_registered,
            "max_register_lag_ms": round(self._timer_max_lag_ns / 1e6, 3),
            "merge_window_ms": round(self.settings.pair_timer_merge_ms, 3),
        }

    def _handle_message(self, msg, recv_ns: int) -> None:  # msg: PtpMessage
        key = msg.key
        key_str = str(key)
        rec = self.store.get_or_create_pair(key)

        # 截止判定: 窗口截止时刻由首帧入站时的配置定下; 即使缺帧还没登记
        # (扫描器合并窗口内), 次帧也按实际入站时刻判定是否赶得上。
        if (
            rec.status in ("awaiting-follow", "awaiting-sync")
            and rec.deadline_perf_ns is not None
            and recv_ns > rec.deadline_perf_ns
        ):
            self._drop_late_frame(rec, msg, recv_ns, already_registered=False)
            return
        if rec.status == "timeout":
            # 缺帧已登记: 同号迟到帧不复活配对(新一轮须先 reset 或换序号)
            self._drop_late_frame(rec, msg, recv_ns, already_registered=True)
            return

        if msg.message_type == MSG_SYNC:
            self.store.stats["ingress_sync"] += 1
            rec.sync_ingress_perf_ns = recv_ns
            rec.sync_ingress_wall = wall_now()
            rec.sync_summary = msg.summary()

            follow_first_pair = rec.follow_ingress_perf_ns is not None and rec.status != "paired"
            if follow_first_pair:
                # Follow_Up 先到并已缓存; Sync 到达 -> 立即配对(乱序但不超时)
                rec.order = "follow-first"
                rec.status = "paired"
                rec.paired_wall = wall_now()
                self._release_timer(rec)  # 配齐即释放计时状态
                self.store.stats["paired"] += 1
                self.store.add_event("paired", f"{key_str} 配对成功(Follow_Up 先到, 乱序)", order="follow-first",
                                     key=key_str)
                for rt in self.paths.values():
                    pr = rec.paths[rt.cfg.path_id]
                    if rec.follow_msg is not None:
                        pr.correction_before_raw = rec.follow_msg.correction_raw
                        pr.correction_before_ns = rec.follow_msg.correction_ns
                    self._enqueue(rt, OutItem("sync", key_str, msg.raw))
                    if rec.follow_msg is not None:
                        self._enqueue(
                            rt,
                            OutItem("follow", key_str, rec.follow_msg.raw,
                                    base_correction_raw=rec.follow_msg.correction_raw),
                        )
            else:
                rec.status = "awaiting-follow"
                self._register_window(rec, recv_ns)
                self.store.add_event(
                    "sync-ingress", f"入站 Sync seq={msg.sequence_id} domain={msg.domain} -> 两路排队发出",
                    key=key_str,
                )
                for rt in self.paths.values():
                    self._enqueue(rt, OutItem("sync", key_str, msg.raw))

        elif msg.message_type == MSG_FOLLOW_UP:
            self.store.stats["ingress_follow_up"] += 1
            rec.follow_ingress_perf_ns = recv_ns
            rec.follow_ingress_wall = wall_now()
            rec.follow_summary = msg.summary()
            rec.follow_msg = msg

            if rec.sync_ingress_perf_ns is not None and rec.status != "paired":
                rec.order = "sync-first"
                rec.status = "paired"
                rec.paired_wall = wall_now()
                self._release_timer(rec)  # 配齐即释放计时状态
                self.store.stats["paired"] += 1
                self.store.add_event("paired", f"{key_str} 配对成功(Sync 先到)", order="sync-first", key=key_str)
                for rt in self.paths.values():
                    pr = rec.paths[rt.cfg.path_id]
                    pr.correction_before_raw = msg.correction_raw
                    pr.correction_before_ns = msg.correction_ns
                    self._enqueue(
                        rt,
                        OutItem("follow", key_str, msg.raw, base_correction_raw=msg.correction_raw),
                    )
            else:
                rec.status = "awaiting-sync"
                self._register_window(rec, recv_ns)
                self.store.add_event(
                    "follow-buffered",
                    f"入站 Follow_Up seq={msg.sequence_id}: Sync 未到, 先缓存等待(允许 Follow_Up 先到)",
                    key=key_str, correction_ns=round(msg.correction_ns, 6),
                )

    def _drop_late_frame(self, rec: PairRecord, msg, recv_ns: int, *, already_registered: bool) -> None:
        """次帧在实际入站时刻已过截止(或缺帧已登记): 不配对、不复活, 丢弃并留痕。"""
        self.store.stats["late_frames"] += 1
        key_str = str(rec.key)
        if already_registered:
            self.store.add_event(
                "late-frame",
                f"{key_str} 缺帧已登记(missing={rec.missing}), 迟到的 {msg.message_type_name} "
                f"不复活配对, 帧丢弃",
                key=key_str, frame=msg.message_type_name, missing=rec.missing,
            )
        else:
            missed_ms = round((recv_ns - (rec.deadline_perf_ns or recv_ns)) / 1e6, 3)
            self.store.add_event(
                "late-frame",
                f"{key_str} 的 {msg.message_type_name} 在实际入站时刻已过配对截止 "
                f"{missed_ms} ms(缺帧尚未登记), 判定赶不上, 帧丢弃",
                key=key_str, frame=msg.message_type_name, missed_by_ms=missed_ms,
            )

    def _enqueue(self, rt: PathRuntime, item: OutItem) -> None:
        rt.queue.put_nowait(item)

    # ------------------------------------------------------------- workers
    async def _path_worker(self, rt: PathRuntime) -> None:
        while True:
            # 先取任务再过闸门: 保证 hold 期间到达的报文已出队但停在闸前,
            # 不会出现"worker 已通过 gate 检查、阻塞在 queue.get 上时被 hold"的竞态。
            item = await rt.queue.get()
            try:
                await rt.gate.wait()
                await self._process_item(rt, item)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 单路异常不影响另一路
                rt.errors += 1
                self.store.stats["egress_errors"] += 1
                self.store.add_event("egress-error", f"{rt.cfg.path_id} 处理 {item.kind} 失败: {exc}",
                                     key=item.key_str)
            finally:
                rt.queue.task_done()

    async def _process_item(self, rt: PathRuntime, item: OutItem) -> None:
        if rt.delay_ms > 0:
            # 单口人为延迟: 发生在 Sync 实际发送之前, 会被驻留测量如实捕获
            await asyncio.sleep(rt.delay_ms / 1000.0)

        rec = self.store.pairs.get(item.key_str)
        pr = rec.paths.get(rt.cfg.path_id) if rec else None

        if item.kind == "sync":
            send_ns = perf_now()
            assert rt.egress_transport is not None and rt.target_addr is not None
            rt.egress_transport.sendto(item.frame, rt.target_addr)
            rt.sync_sent += 1
            self.store.stats["egress_sync"] += 1
            rt.last_sync_wall = wall_now()
            if pr is not None:
                pr.sync_egress_perf_ns = send_ns
                pr.sync_egress_wall = rt.last_sync_wall
                if rec is not None and rec.sync_ingress_perf_ns is not None:
                    residence = send_ns - rec.sync_ingress_perf_ns
                    pr.residence_ns = residence
                    rt.last_residence_ns = residence
            self.store.add_event(
                "egress-sync",
                f"{rt.cfg.path_id} 发出 Sync seq={self._seq_of(item.frame)}",
                key=item.key_str,
                residence_ns=(pr.residence_ns if pr else None),
                residence_ms=(round(pr.residence_ns / 1e6, 6) if pr and pr.residence_ns is not None else None),
            )
            return

        # follow
        frame_to_send = item.frame
        if pr is not None:
            pr.correction_before_raw = item.base_correction_raw if item.base_correction_raw is not None else pr.correction_before_raw
            if pr.residence_ns is not None and item.base_correction_raw is not None:
                new_raw = item.base_correction_raw + pr.residence_ns * CORRECTION_SCALE
                frame_to_send = patch_correction(item.frame, new_raw)
                pr.residence_added_ns = pr.residence_ns
                pr.correction_after_raw = new_raw
                pr.correction_after_ns = new_raw / CORRECTION_SCALE
            else:
                pr.correction_after_raw = pr.correction_before_raw
                pr.correction_after_ns = pr.correction_before_ns
                if item.note:
                    pr.note = item.note
        send_ns = perf_now()
        assert rt.egress_transport is not None and rt.target_addr is not None
        rt.egress_transport.sendto(frame_to_send, rt.target_addr)
        rt.follow_sent += 1
        self.store.stats["egress_follow_up"] += 1
        if pr is not None:
            pr.follow_egress_perf_ns = send_ns
            pr.follow_egress_wall = wall_now()
            pr.follow_forwarded = True
        self.store.add_event(
            "egress-follow",
            f"{rt.cfg.path_id} 发出 Follow_Up seq={self._seq_of(item.frame)} "
            f"修正值 {('%.3f' % pr.correction_before_ns) if pr and pr.correction_before_ns is not None else '?'}ns + "
            f"驻留 {('%.3fms' % (pr.residence_ns / 1e6)) if pr and pr.residence_ns is not None else '?'} "
            f"-> {('%.3f' % pr.correction_after_ns) if pr and pr.correction_after_ns is not None else '?'}ns",
            key=item.key_str,
            residence_ns=(pr.residence_ns if pr else None),
            correction_after_ns=(round(pr.correction_after_ns, 6) if pr and pr.correction_after_ns is not None else None),
        )

    @staticmethod
    def _seq_of(frame: bytes) -> int:
        return int.from_bytes(frame[30:32], "big") if len(frame) >= 32 else -1

    # ------------------------------------------------------------ injection
    async def _send_inject(self, frame: bytes) -> None:
        assert self._inject_transport is not None and self._ingress_addr is not None
        self._inject_transport.sendto(frame, self._ingress_addr)
        # 让出一次事件循环, 保证同序帧按 send 顺序进入接收回调队列
        await asyncio.sleep(0)

    async def inject_burst(
        self,
        *,
        order: str = "sync-first",
        gap_ms: float = 30.0,
        count: int = 1,
        sequence_id: Optional[int] = None,
        domain: int = 0,
        source_clock_id: str = "020000fffe000001",
        source_port: int = 1,
        correction_ns: float = 0.0,
        origin_seconds: Optional[int] = None,
        origin_nanos: int = 0,
        burst_gap_ms: float = 150.0,
    ) -> list[dict[str, Any]]:
        """以 GM 身份经真实 UDP 向入站口发送一对(或多对) Sync/Follow_Up。"""
        if order not in ("sync-first", "follow-first"):
            raise ValueError("order must be 'sync-first' or 'follow-first'")
        clock = clock_id_from_hex(source_clock_id)
        results: list[dict[str, Any]] = []
        for i in range(max(1, count)):
            if sequence_id is None:
                self.store.auto_seq += 1
                seq = self.store.auto_seq
            else:
                seq = sequence_id + i
            sync_frame = build_sync(
                domain=domain, sequence_id=seq, clock_id=clock, source_port=source_port,
                origin_seconds=origin_seconds, origin_nanos=origin_nanos, correction_ns=0,
            )
            follow_frame = build_follow_up(
                domain=domain, sequence_id=seq, clock_id=clock, source_port=source_port,
                precise_seconds=origin_seconds, precise_nanos=origin_nanos, correction_ns=correction_ns,
            )
            if order == "follow-first":
                await self._send_inject(follow_frame)
                await asyncio.sleep(max(0.0, gap_ms) / 1000.0)
                await self._send_inject(sync_frame)
                sent_order = "follow-first"
            else:
                await self._send_inject(sync_frame)
                await asyncio.sleep(max(0.0, gap_ms) / 1000.0)
                await self._send_inject(follow_frame)
                sent_order = "sync-first"
            key = f"d{domain}/{clock.hex()}/p{source_port}/seq{seq}"
            results.append({
                "key": key,
                "domain": domain,
                "source_clock_id": clock.hex(),
                "source_port": source_port,
                "sequence_id": seq,
                "sent_order": sent_order,
                "gap_ms": gap_ms,
                "follow_original_correction_ns": correction_ns,
            })
            self.store.add_event("drill-burst", f"演练注入 {sent_order} 报文对 {key}", **results[-1])
            if i + 1 < count:
                await asyncio.sleep(max(0.0, burst_gap_ms) / 1000.0)
        return results

    async def inject_single(
        self,
        kind: str,
        *,
        sequence_id: Optional[int] = None,
        domain: int = 0,
        source_clock_id: str = "020000fffe000001",
        source_port: int = 1,
        correction_ns: float = 0.0,
    ) -> dict[str, Any]:
        clock = clock_id_from_hex(source_clock_id)
        if sequence_id is None:
            self.store.auto_seq += 1
            seq = self.store.auto_seq
        else:
            seq = sequence_id
        if kind == "sync":
            frame = build_sync(domain=domain, sequence_id=seq, clock_id=clock, source_port=source_port)
        elif kind == "follow":
            frame = build_follow_up(
                domain=domain, sequence_id=seq, clock_id=clock, source_port=source_port,
                correction_ns=correction_ns,
            )
        else:
            raise ValueError("kind must be 'sync' or 'follow'")
        await self._send_inject(frame)
        key = f"d{domain}/{clock.hex()}/p{source_port}/seq{seq}"
        self.store.add_event("drill-inject", f"演练注入单帧 {kind} {key}", frame_kind=kind, key=key)
        return {"key": key, "kind": kind, "sequence_id": seq, "domain": domain,
                "source_clock_id": clock.hex(), "source_port": source_port}

    async def send_hex_frames(self, frames_hex: list[str], gap_ms: float = 20.0) -> list[dict[str, Any]]:
        sent = []
        for idx, hex_text in enumerate(frames_hex):
            data = bytes.fromhex(hex_text.strip().replace(" ", ""))
            await self._send_inject(data)
            sent.append({"index": idx, "length": len(data), "hex": data.hex()})
            if idx + 1 < len(frames_hex):
                await asyncio.sleep(max(0.0, gap_ms) / 1000.0)
        self.store.add_event("drill-hex", f"按给定顺序注入 {len(frames_hex)} 帧原始 HEX")
        return sent
