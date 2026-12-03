"""配对计时器(共享扫描器)测试: 缺帧压测下计时对象有界、合并登记、
长短期限交错、按实际入站时刻判定、reset 后新一轮截止。

全部经真实 asyncio UDP 环回, 端口由内核分配。
"""

from __future__ import annotations

import asyncio
import socket
import time
import unittest

from app.config import PathConfig, Settings
from app.engine import TransparentClock
from app.ptp import PairKey, build_sync


def make_settings(pair_timeout_s: float = 0.3, merge_ms: float = 20.0) -> Settings:
    return Settings(
        http_host="127.0.0.1",
        http_port=0,
        ingress_bind="127.0.0.1",
        ingress_port=0,
        ingress_target_host="127.0.0.1",
        pair_timeout_s=pair_timeout_s,
        timeout_action="drop",
        event_log_path="",
        captured_per_path=500,
        pairs_keep=1000,
        paths=(
            PathConfig("path-a", "A路", "127.0.0.1", 0, 0),
            PathConfig("path-b", "B路", "127.0.0.1", 0, 0),
        ),
        pair_timer_merge_ms=merge_ms,
    )


async def wait_until(pred, timeout: float = 8.0, interval: float = 0.02) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        await asyncio.sleep(interval)
    return pred()


class PairTimerTests(unittest.IsolatedAsyncioTestCase):
    """默认: 配对超时 0.3s, 合并窗口 20ms。"""

    pair_timeout_s = 0.3
    merge_ms = 20.0

    async def asyncSetUp(self) -> None:
        self.settings = make_settings(self.pair_timeout_s, self.merge_ms)
        self.engine = TransparentClock(self.settings)
        await self.engine.start()
        self.clock = "020000fffe000001"
        self.key = lambda seq: PairKey(0, self.clock, 1, seq)  # noqa: E731

    async def asyncTearDown(self) -> None:
        await self.engine.stop()

    def _rec(self, seq: int):
        return self.engine.store.get_pair(self.key(seq))

    def _timer(self) -> dict:
        return self.engine.timer_status_dict()

    def _storm_sync_only(self, n: int, base_seq: int = 20000) -> None:
        """模拟缺帧压测: 裸 UDP socket 背靠背连发 n 个只含 Sync 的报文。"""
        addr = self.engine._ingress_addr
        self.assertIsNotNone(addr)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            for i in range(n):
                sock.sendto(build_sync(sequence_id=base_seq + i), addr)
        finally:
            sock.close()

    async def test_01_timer_objects_bounded_under_sync_only_storm(self) -> None:
        """120 个只发 Sync 的待配对窗口: 计时任务+回调合计 <=2, 任务数不随窗口增长。"""
        n = 120
        baseline_tasks = len(asyncio.all_tasks())
        self._storm_sync_only(n)
        ok = await wait_until(lambda: self.engine._timer_live == n)
        self.assertTrue(ok, f"待配对窗口数={self.engine._timer_live}, 期望 {n}")
        t = self._timer()
        # 核心约束: 等待配对用的计时任务和定时回调合计最多两个
        self.assertLessEqual(t["timer_objects_total"], 2)
        self.assertEqual(t["timer_tasks"], 1)
        self.assertLessEqual(t["timer_callbacks"], 1)
        self.assertEqual(t["pending_windows"], n)
        # 没有每对一个任务: 总任务数相对基线基本不增
        self.assertLessEqual(len(asyncio.all_tasks()), baseline_tasks + 2,
                             f"任务数 {len(asyncio.all_tasks())} 相对基线 {baseline_tasks} 异常增长")
        pair_timer_tasks = [x for x in asyncio.all_tasks() if x.get_name() == "pair-timer"]
        self.assertEqual(len(pair_timer_tasks), 1)
        # 状态查询在压测期间随时可用(值班员视角)
        self.assertEqual(len(self.engine.store.list_pairs(status="awaiting-follow", limit=200)), n)

        # 集中到期: 全部登记为 timeout/missing=follow
        ok = await wait_until(lambda: self.engine.store.stats["timeout"] == n, timeout=8.0)
        self.assertTrue(ok, f"timeout 数={self.engine.store.stats['timeout']}")
        t = self._timer()
        self.assertEqual(t["timeouts_registered"], n)
        self.assertEqual(t["pending_windows"], 0)
        self.assertLessEqual(t["timer_objects_total"], 2)
        # 合并登记: 截止相差 20ms 以内的合并为一批, 批次/唤醒远少于每对一次
        self.assertGreaterEqual(t["merged_batches"], 1)
        self.assertLessEqual(t["sweep_batches"], 15, f"批次过多: {t}")
        self.assertLessEqual(t["wakeups"], 30, f"唤醒过多: {t}")
        self.assertGreaterEqual(t["max_batch_size"], 10,
                                f"成批到达未合并登记: {t}")
        # 最长登记滞后: 合并窗口 20ms + 调度余量
        self.assertLessEqual(t["max_register_lag_ms"], 250.0)
        self.assertGreater(t["max_register_lag_ms"], 0.0)
        # 每对都按原规则处理了一次
        for rec in self.engine.store.list_pairs(limit=200):
            self.assertEqual(rec.status, "timeout")
            self.assertEqual(rec.missing, "follow")
        ok = await wait_until(lambda: len(self.engine._timer_heap) == 0)
        self.assertTrue(ok, "扫描器归位后截止堆应为空")

    async def test_02_interleaved_long_short_deadlines(self) -> None:
        """长短期限交错: 截止按首帧入站时的配置快照, 堆按截止时刻而非到达序到期。"""
        async def inject_and_wait_registered(seq: int) -> None:
            await self.engine.inject_single("sync", sequence_id=seq)
            # 等首帧真正入站登记(截止快照发生在入站回调里), 再改下一档配置
            ok = await wait_until(
                lambda: self._rec(seq) is not None and self._rec(seq).deadline_perf_ns is not None
            )
            self.assertTrue(ok, f"seq={seq} 未及时登记")

        self.engine.update_pair_timeout(0.3)
        await inject_and_wait_registered(3001)  # 短
        self.engine.update_pair_timeout(1.2)
        await inject_and_wait_registered(3002)  # 长
        self.engine.update_pair_timeout(0.3)
        await inject_and_wait_registered(3003)  # 短
        # 配置快照于各自首帧入站时刻
        for seq, expect in ((3001, 0.3), (3002, 1.2), (3003, 0.3)):
            rec = self._rec(seq)
            self.assertIsNotNone(rec)
            self.assertAlmostEqual(rec.timeout_s, expect, places=3)
            self.assertIsNotNone(rec.deadline_perf_ns)
        # 两个短窗口先到期(虽 3002 的窗口登记在 3003 之前)
        ok = await wait_until(
            lambda: self._rec(3001).status == "timeout" and self._rec(3003).status == "timeout",
            timeout=4.0,
        )
        self.assertTrue(ok, "短窗口未按时到期")
        self.assertEqual(self._rec(3002).status, "awaiting-follow", "长窗口不应被提前登记")
        self.assertEqual(self.engine._timer_live, 1)
        # 长窗口按自己的截止时刻到期
        ok = await wait_until(lambda: self._rec(3002).status == "timeout", timeout=4.0)
        self.assertTrue(ok, "长窗口未到期")
        for seq in (3001, 3002, 3003):
            self.assertEqual(self._rec(seq).missing, "follow")
        self.assertEqual(self.engine._timer_live, 0)

    async def test_03_late_frame_after_registration_does_not_revive(self) -> None:
        """缺帧已登记后, 同号迟到帧按实际入站时刻判定: 不复活配对。"""
        seq = 3100
        await self.engine.inject_single("sync", sequence_id=seq)
        ok = await wait_until(lambda: self._rec(seq) is not None and self._rec(seq).status == "timeout",
                              timeout=4.0)
        self.assertTrue(ok)
        self.assertEqual(self._rec(seq).missing, "follow")
        paired_before = self.engine.store.stats["paired"]
        # 迟到的 Follow_Up: 窗口已关闭, 不得复活
        await self.engine.inject_single("follow", sequence_id=seq, correction_ns=555.0)
        await asyncio.sleep(0.2)
        rec = self._rec(seq)
        self.assertEqual(rec.status, "timeout")
        self.assertEqual(self.engine.store.stats["paired"], paired_before)
        self.assertEqual(self.engine.store.stats["late_frames"], 1)
        kinds = [e.kind for e in self.engine.store.events]
        self.assertIn("late-frame", kinds)
        for pid in ("path-a", "path-b"):
            caps = self.engine.store.list_captured(pid, sequence_id=seq)
            self.assertEqual([c.message_type for c in caps], ["Sync"])

    async def test_04_reset_then_same_seq_uses_new_window(self) -> None:
        """reset 后同号报文按新一轮截止时刻处理, 不受上一轮残留影响。"""
        seq = 3200
        await self.engine.inject_single("sync", sequence_id=seq)
        ok = await wait_until(lambda: self._rec(seq) is not None and self._rec(seq).status == "timeout",
                              timeout=4.0)
        self.assertTrue(ok)
        self.engine.reset_runtime()
        self.assertEqual(len(self.engine.store.pairs), 0)
        self.assertEqual(self.engine._timer_live, 0)
        self.assertEqual(len(self.engine._timer_heap), 0)
        self.assertEqual(self._timer()["timeouts_registered"], 0)
        # 同号报文再次入站: 新窗口、新截止
        await self.engine.inject_single("sync", sequence_id=seq)
        ok = await wait_until(lambda: self._rec(seq) is not None)
        self.assertTrue(ok)
        rec = self._rec(seq)
        self.assertEqual(rec.status, "awaiting-follow")
        self.assertIsNotNone(rec.deadline_perf_ns)
        d = rec.to_dict()
        self.assertIsNotNone(d["pair_deadline_remaining_ms"])
        self.assertGreater(d["pair_deadline_remaining_ms"], 0)
        # 未到新截止前不得被上一轮残留判超时
        await asyncio.sleep(0.15)
        self.assertEqual(self._rec(seq).status, "awaiting-follow")
        # 新截止到期后正常登记一次
        ok = await wait_until(lambda: self._rec(seq).status == "timeout", timeout=4.0)
        self.assertTrue(ok)
        self.assertEqual(self._rec(seq).missing, "follow")
        self.assertEqual(self.engine.store.stats["timeout"], 1)
        self.assertEqual(self._timer()["timeouts_registered"], 1)

    async def test_05_paired_releases_timer_and_forwarding_survives_storm(self) -> None:
        """配齐即释放计时状态; 缺帧压测期间按时配齐的报文两路照常转发。"""
        n = 100
        for _ in range(n):
            await self.engine.inject_single("sync")
        ok = await wait_until(lambda: self.engine._timer_live == n)
        self.assertTrue(ok)
        # 压测窗口未到期时, 正常一对报文配齐并两路转发
        seq = 3300
        await self.engine.inject_burst(sequence_id=seq, gap_ms=10, correction_ns=100.0)
        ok = await wait_until(
            lambda: self._rec(seq) is not None and self._rec(seq).status == "paired", timeout=4.0
        )
        self.assertTrue(ok, "压测期间正常报文未及时配齐")
        rec = self._rec(seq)
        self.assertIsNone(rec.deadline_perf_ns, "配齐后应释放计时状态")
        self.assertEqual(self.engine._timer_live, n)
        for pid in ("path-a", "path-b"):
            ok = await wait_until(
                lambda pid=pid: [c.message_type for c in self.engine.store.list_captured(pid, sequence_id=seq)]
                == ["Follow_Up", "Sync"]  # list_captured 最新在前
                or [c.message_type for c in reversed(self.engine.store.list_captured(pid, sequence_id=seq))]
                == ["Sync", "Follow_Up"],
                timeout=4.0,
            )
            self.assertTrue(ok, f"{pid} 未收齐正常配对的转发报文")
        # 压测批量到期后, 计时状态全部归零
        ok = await wait_until(lambda: self.engine.store.stats["timeout"] == n, timeout=8.0)
        self.assertTrue(ok)
        self.assertEqual(self.engine._timer_live, 0)
        t = self._timer()
        self.assertEqual(t["pending_windows"], 0)
        self.assertLessEqual(t["timer_objects_total"], 2)
        # 正常那对仍是 paired, 未被压测波及
        self.assertEqual(self._rec(seq).status, "paired")


class LateFrameBeforeRegistrationTests(unittest.IsolatedAsyncioTestCase):
    """缺帧还没登记时, 次帧按实际入站时刻判定是否赶得上。

    用"暂停扫描器"模拟事件循环滞后/集中登记未完成的窗口期:
    截止已过、登记未发生时注入次帧, 验证判定逻辑不依赖登记状态。
    """

    async def asyncSetUp(self) -> None:
        self.settings = make_settings(pair_timeout_s=0.3, merge_ms=20.0)
        self.engine = TransparentClock(self.settings)
        await self.engine.start()
        self.clock = "020000fffe000001"
        self.key = lambda seq: PairKey(0, self.clock, 1, seq)  # noqa: E731

    async def asyncTearDown(self) -> None:
        await self.engine.stop()

    def _rec(self, seq: int):
        return self.engine.store.get_pair(self.key(seq))

    async def _pause_sweeper(self) -> None:
        self.engine._timer_task.cancel()
        try:
            await self.engine._timer_task
        except asyncio.CancelledError:
            pass

    def _resume_sweeper(self) -> None:
        loop = asyncio.get_running_loop()
        self.engine._timer_task = loop.create_task(self.engine._pair_timer_loop(), name="pair-timer")

    async def test_10_late_frame_judged_by_arrival_even_before_registration(self) -> None:
        await self._pause_sweeper()  # 扫描器未来相当长时间内不会登记任何缺帧
        await self.engine.inject_single("sync", sequence_id=4100)
        await self.engine.inject_single("sync", sequence_id=4101)
        ok = await wait_until(lambda: self.engine._timer_live == 2)
        self.assertTrue(ok)
        # 等过 0.3s 截止: 窗口实际已过期, 但缺帧尚未登记(状态仍 awaiting)
        await asyncio.sleep(0.5)
        for seq in (4100, 4101):
            self.assertEqual(self._rec(seq).status, "awaiting-follow", "扫描器未醒, 不应提前登记")
        # 此刻注入 Follow_Up: 按实际入站时刻已过截止 -> 判定赶不上, 不配对
        await self.engine.inject_single("follow", sequence_id=4100, correction_ns=1.0)
        await self.engine.inject_single("follow", sequence_id=4101, correction_ns=2.0)
        await asyncio.sleep(0.2)
        for seq in (4100, 4101):
            rec = self._rec(seq)
            self.assertEqual(rec.status, "awaiting-follow", "迟到帧不得配齐已过期窗口")
            self.assertIsNone(rec.follow_ingress_perf_ns, "迟到帧不计入窗口")
        self.assertEqual(self.engine.store.stats["paired"], 0)
        self.assertEqual(self.engine.store.stats["late_frames"], 2)
        late_events = [e for e in self.engine.store.events if e.kind == "late-frame"]
        self.assertEqual(len(late_events), 2)
        # 扫描器恢复后按原规则补登记(每对一次)
        self._resume_sweeper()
        ok = await wait_until(lambda: self.engine.store.stats["timeout"] == 2, timeout=4.0)
        self.assertTrue(ok, "扫描器恢复后应补登记缺帧")
        for seq in (4100, 4101):
            self.assertEqual(self._rec(seq).missing, "follow")
        self.assertEqual(self.engine._timer_live, 0)
        # 补登记滞后应被如实记录(>400ms, 远超合并窗口)
        self.assertGreater(self.engine.timer_status_dict()["max_register_lag_ms"], 400.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
