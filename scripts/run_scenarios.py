#!/usr/bin/env python3
"""端到端场景核验: 对正在运行的 FastAPI 演练台执行必测场景并核对结果。

场景:
  S1 单口延迟   : A 路加 120ms 人为延迟, 核对 A/B 各自驻留与 correction 增量
  S2 乱序       : /api/drill/reorder 让 Follow_Up 先到, 核对配对与出口顺序
  S3 暂缓一路   : hold B 路, 核对 A 照常收发、B 积压; resume 后 B 补出且驻留含暂缓时长
  S4 配对超时   : 只发 Sync / 只发 Follow_Up, 核对 timeout + missing 记录与实收
  S5 外部 UDP   : 用 scripts/ptp_drill.py 经真实 UDP 入站口再打一对(可选)
  S6 配对计时器 : 缺帧压测(成批只发 Sync/Follow_Up)下计时任务+回调<=2、20ms 合并登记、
                  集中到期时值班员可查状态且两路照常转发、长短期限交错、reset 后同号新窗口

只用标准库(+ 可选 app.ptp 构造帧); 输出人类可读表格 + JSON 报告; 任一断言失败退出码 1。

用法:
  python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 \
      --udp-host 127.0.0.1 --udp-port 3190 --report data/verify-report.json
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent


class CheckRunner:
    def __init__(self, base_url: str, report_path: Path):
        self.base_url = base_url.rstrip("/")
        self.report_path = report_path
        self.checks: list[dict[str, Any]] = []
        self.scenarios: dict[str, Any] = {}
        self.metrics: list[dict[str, Any]] = []

    # ------------------------------------------------------------ http
    def request(self, method: str, path: str, body: Optional[dict] = None, timeout: float = 15) -> Any:
        url = self.base_url + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(f"HTTP {exc.code} {method} {path}: {detail[:500]}") from exc

    def get(self, path: str) -> Any:
        return self.request("GET", path)

    def post(self, path: str, body: Optional[dict] = None) -> Any:
        return self.request("POST", path, body if body is not None else {})

    def put(self, path: str, body: dict) -> Any:
        return self.request("PUT", path, body)

    # ------------------------------------------------------------ helpers
    def check(self, name: str, ok: bool, detail: str = "", **metrics: Any) -> bool:
        rec = {"name": name, "ok": bool(ok), "detail": detail, "metrics": metrics}
        self.checks.append(rec)
        flag = "PASS" if ok else "FAIL"
        print(f"  [{flag}] {name}" + (f" -- {detail}" if detail else ""))
        if metrics:
            self.metrics.append({"check": name, **metrics})
        return bool(ok)

    def wait_until(self, pred: Callable[[], bool], timeout: float = 8.0, interval: float = 0.15) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if pred():
                    return True
            except Exception:
                pass
            time.sleep(interval)
        try:
            return pred()
        except Exception:
            return False

    def wait_health(self, timeout: float = 30.0) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                h = self.get("/healthz")
                if h.get("status") == "ok":
                    return True
            except Exception:
                time.sleep(0.5)
        return False

    def pair(self, seq: int, domain: int = 0, clock: str = "020000fffe000001", port: int = 1) -> Optional[dict]:
        try:
            return self.get(
                f"/api/pair?domain={domain}&source_clock_id={clock}&source_port={port}&sequence_id={seq}"
            )
        except RuntimeError:
            return None

    def wait_pair(self, seq: int, status: Optional[str] = None, timeout: float = 10.0) -> dict:
        def pred() -> bool:
            rec = self.pair(seq)
            return rec is not None and (status is None or rec.get("status") == status)
        ok = self.wait_until(pred, timeout=timeout)
        rec = self.pair(seq)
        if rec is None:
            raise RuntimeError(f"配对记录 seq={seq} 不存在")
        if status and rec.get("status") != status:
            raise RuntimeError(f"seq={seq} 状态 {rec.get('status')} != {status}")
        if not ok:
            raise RuntimeError(f"等待 seq={seq} 状态 {status} 超时, 当前 {rec.get('status')}")
        return rec

    def wait_settled(self, seq: int, timeout: float = 15.0) -> dict:
        """等待配对记录在所有路径上的 Follow 都已发出(或配对超时), 返回最新快照。"""
        def pred() -> bool:
            rec = self.pair(seq)
            if rec is None:
                return False
            if rec.get("status") == "timeout":
                return True
            return bool(rec["paths"]) and all(p.get("follow_forwarded") for p in rec["paths"])
        self.wait_until(pred, timeout=timeout, interval=0.1)
        rec = self.pair(seq)
        if rec is None:
            raise RuntimeError(f"配对记录 seq={seq} 不存在")
        return rec

    def captured(self, path_id: str, seq: int) -> list[dict]:
        r = self.get(f"/api/paths/{path_id}/captured?limit=200&sequence_id={seq}")
        return list(reversed(r["packets"]))  # 时间正序

    def wait_captured_types(self, path_id: str, seq: int, types: list[str], timeout: float = 8.0) -> list[dict]:
        def pred() -> bool:
            caps = self.captured(path_id, seq)
            return [c["message_type"] for c in caps] == types
        if not self.wait_until(pred, timeout=timeout):
            caps = self.captured(path_id, seq)
            raise RuntimeError(f"{path_id} seq={seq} 实收类型 {[c['message_type'] for c in caps]} != {types}")
        return self.captured(path_id, seq)

    @staticmethod
    def path_result(pair_rec: dict, path_id: str) -> dict:
        for p in pair_rec["paths"]:
            if p["path_id"] == path_id:
                return p
        raise KeyError(path_id)

    def check_correction_chain(self, tag: str, seq: int, pair_rec: dict) -> None:
        """核对 新修正 = 原修正 + 本路驻留, 且下游实收 Follow 的修正值一致。"""
        for pid in ("path-a", "path-b"):
            pr = self.path_result(pair_rec, pid)
            caps = self.captured(pid, seq)
            follows = [c for c in caps if c["message_type"] == "Follow_Up"]
            cap_follow = follows[-1] if follows else None
            chain_complete = (
                pr.get("residence_ns") is not None
                and pr.get("correction_before_ns") is not None
                and pr.get("correction_after_ns") is not None
            )
            ok_chain = chain_complete and abs(
                (pr["correction_after_ns"] - pr["correction_before_ns"]) - pr["residence_ns"]
            ) < 0.01
            ok_cap = cap_follow is not None and chain_complete and abs(
                cap_follow["correction_ns"] - pr["correction_after_ns"]
            ) < 0.01
            self.check(
                f"{tag} {pid} 修正链(原修正+驻留=新修正)且与下游实收一致",
                ok_chain and ok_cap,
                detail=(
                    f"驻留={pr.get('residence_ms')}ms, 原={pr.get('correction_before_ns')}ns, "
                    f"新={pr.get('correction_after_ns')}ns, 下游Follow correction="
                    f"{cap_follow['correction_ns'] if cap_follow else '缺失'}ns"
                ),
                residence_ms=pr.get("residence_ms"),
                correction_before_ns=pr.get("correction_before_ns"),
                correction_after_ns=pr.get("correction_after_ns"),
                captured_follow_correction_ns=cap_follow["correction_ns"] if cap_follow else None,
            )

    # ------------------------------------------------------------ scenarios
    def run(self, udp_host: Optional[str], udp_port: int, skip_udp: bool) -> int:
        print(f"== 目标服务: {self.base_url} ==")
        if not self.wait_health():
            print("服务健康检查失败, 请先启动: docker compose up --build 或 /tmp/ptpvenv/bin/python -m uvicorn ...")
            return 2
        h = self.get("/healthz")
        print(f"   healthz ok, stats={h.get('stats')}")

        # 干净起点 + 复位控制面
        self.post("/api/reset")
        self.put("/api/config", {"pair_timeout_s": 2.0, "timeout_action": "drop"})
        self.post("/api/paths/path-a/control", {"held": False, "delay_ms": 0})
        self.post("/api/paths/path-b/control", {"held": False, "delay_ms": 0})
        time.sleep(0.2)

        self.scenarios["S1_single_port_delay"] = self.s1_delay()
        self.scenarios["S2_reorder"] = self.s2_reorder()
        self.scenarios["S3_hold_one_path"] = self.s3_hold()
        self.scenarios["S4_pair_timeout"] = self.s4_timeout()
        if not skip_udp and udp_host:
            self.scenarios["S5_external_udp_client"] = self.s5_external_udp(udp_host, udp_port)
        else:
            print("== S5 外部 UDP 客户端: 跳过 ==")
        self.scenarios["S6_pair_timer"] = self.s6_pair_timer(udp_host, udp_port)

        self.write_report()
        failed = [c for c in self.checks if not c["ok"]]
        print(f"\n== 汇总: {len(self.checks) - len(failed)}/{len(self.checks)} 项断言通过 ==")
        if failed:
            for c in failed:
                print(f"  FAIL: {c['name']} -- {c['detail']}")
            return 1
        print("全部场景核验通过。报告: " + str(self.report_path))
        return 0

    def s1_delay(self) -> dict:
        print("\n== S1 单口延迟: A 路注入 120ms 人为延迟, B 路无延迟 ==")
        seq = 2101
        self.post("/api/paths/path-a/delay", {"delay_ms": 120})
        self.post("/api/paths/path-b/delay", {"delay_ms": 0})
        self.post("/api/drill/burst", {
            "order": "sync-first", "sequence_id": seq, "gap_ms": 20, "correction_ns": 2500.0,
        })
        rec = self.wait_pair(seq, status="paired", timeout=10)
        for pid in ("path-a", "path-b"):
            self.wait_captured_types(pid, seq, ["Sync", "Follow_Up"], timeout=10)
        rec = self.wait_settled(seq, timeout=15)  # A 路有 120ms 延迟, 等两路 Follow 均发出
        pa = self.path_result(rec, "path-a")
        pb = self.path_result(rec, "path-b")
        a_ms, b_ms = pa["residence_ms"] or -1, pb["residence_ms"] or -1
        self.check("S1 配对顺序 sync-first", rec["order"] == "sync-first", f"order={rec['order']}")
        self.check("S1 A路驻留覆盖120ms人为延迟(>=100ms)", a_ms >= 100.0, f"A residence={a_ms} ms")
        self.check("S1 A路驻留上限合理(<500ms)", a_ms < 500.0, f"A residence={a_ms} ms")
        self.check("S1 B路无额外延迟(<150ms)", b_ms < 150.0, f"B residence={b_ms} ms")
        self.check("S1 两路驻留差体现单口延迟(A-B>=80ms)", a_ms - b_ms >= 80.0,
                   f"A={a_ms} ms, B={b_ms} ms, diff={round(a_ms - b_ms, 3)} ms")
        self.check("S1 Follow 原修正值保留(2500ns)", abs(pa["correction_before_ns"] - 2500.0) < 0.01,
                   f"before={pa['correction_before_ns']} ns")
        self.check_correction_chain("S1", seq, rec)
        self.post("/api/paths/path-a/delay", {"delay_ms": 0})
        return {"seq": seq, "path_a_residence_ms": a_ms, "path_b_residence_ms": b_ms}

    def s2_reorder(self) -> dict:
        print("\n== S2 乱序: /api/drill/reorder 先发 Follow_Up 再发 Sync ==")
        seq = 2202
        self.post("/api/drill/reorder", {"sequence_id": seq, "gap_ms": 60, "correction_ns": 0.0})
        rec = self.wait_pair(seq, status="paired", timeout=10)
        self.check("S2 引擎识别为 follow-first 乱序并配对成功", rec["order"] == "follow-first",
                   f"order={rec['order']}, status={rec['status']}")
        events = self.get("/api/events?limit=200")["events"]
        saw_buffer = any(e["kind"] == "follow-buffered" and str(seq) in e["message"] for e in events)
        self.check("S2 事件流记录了 Follow_Up 先到缓存", saw_buffer)
        for pid in ("path-a", "path-b"):
            caps = self.wait_captured_types(pid, seq, ["Sync", "Follow_Up"], timeout=10)
            self.check(f"S2 {pid} 出口仍严格先 Sync 后 Follow_Up",
                       [c["message_type"] for c in caps] == ["Sync", "Follow_Up"],
                       f"实收顺序={[c['message_type'] for c in caps]}")
        rec = self.wait_settled(seq, timeout=10)
        self.check_correction_chain("S2", seq, rec)
        return {"seq": seq, "order": rec["order"]}

    def s3_hold(self) -> dict:
        print("\n== S3 暂缓一路出口: hold B, A 照常; 观察 B 积压后恢复 ==")
        seq = 2303
        self.post("/api/paths/path-b/hold", {"held": True})
        time.sleep(0.15)
        self.post("/api/drill/burst", {"order": "sync-first", "sequence_id": seq, "gap_ms": 20})
        rec = self.wait_pair(seq, status="paired", timeout=10)
        # A 路应很快收齐两帧(另一路照常转发)
        caps_a = self.wait_captured_types("path-a", seq, ["Sync", "Follow_Up"], timeout=8)
        self.check("S3 暂缓B期间 A路照常收到 Sync+Follow", len(caps_a) == 2,
                   f"A实收={[c['message_type'] for c in caps_a]}")
        # 再保持暂缓 ~0.8s, B 不应有任何实收, 且配对记录里 B 的 Sync 尚未发出
        time.sleep(0.8)
        caps_b_held = self.captured("path-b", seq)
        rec_held = self.pair(seq)
        pb_held = self.path_result(rec_held, "path-b")
        pa_held = self.path_result(rec_held, "path-a")
        self.check("S3 B路暂缓期间下游零实收(报文积压)", caps_b_held == [], f"B实收帧数={len(caps_b_held)}")
        self.check("S3 配对记录显示 B 的 Sync 尚未出口", pb_held["sync_egress_wall"] is None,
                   f"B sync_egress_wall={pb_held['sync_egress_wall']}")
        self.check("S3 A路在暂缓期间已完成驻留测量(<150ms)",
                   (pa_held["residence_ms"] or 999) < 150.0, f"A residence={pa_held['residence_ms']} ms")
        hold_span_start = time.monotonic()
        self.post("/api/paths/path-b/resume")
        caps_b = self.wait_captured_types("path-b", seq, ["Sync", "Follow_Up"], timeout=10)
        flush_wait = time.monotonic() - hold_span_start
        rec_after = self.wait_settled(seq, timeout=8)
        pb = self.path_result(rec_after, "path-b")
        pa = self.path_result(rec_after, "path-a")
        b_ms = pb["residence_ms"] or -1
        a_ms = pa["residence_ms"] or -1
        self.check("S3 恢复后 B路按先Sync后Follow补出",
                   [c["message_type"] for c in caps_b] == ["Sync", "Follow_Up"],
                   f"B实收顺序={[c['message_type'] for c in caps_b]}, 恢复后等待={flush_wait:.2f}s")
        self.check("S3 B路驻留如实包含暂缓时长(>=700ms)", b_ms >= 700.0, f"B residence={b_ms} ms")
        self.check("S3 A路驻留不受B暂缓影响(<150ms)", a_ms < 150.0, f"A residence={a_ms} ms")
        self.check_correction_chain("S3", seq, rec_after)
        # 恢复控制面, 避免影响后续场景
        self.post("/api/paths/path-b/hold", {"held": False})
        return {"seq": seq, "path_a_residence_ms": a_ms, "path_b_residence_ms": b_ms,
                "resume_flush_wait_s": round(flush_wait, 3)}

    def s4_timeout(self) -> dict:
        print("\n== S4 配对超时: 短超时 0.6s, 分别只发 Sync / 只发 Follow_Up ==")
        self.put("/api/config", {"pair_timeout_s": 0.6, "timeout_action": "drop"})
        self.post("/api/reset")
        # S4a: Sync only
        seq_s = 2404
        self.post("/api/drill/sync-only", {"sequence_id": seq_s})
        rec_s = self.wait_pair(seq_s, status="timeout", timeout=6)
        self.check("S4a 只发Sync -> 配对超时且 missing=follow",
                   rec_s["status"] == "timeout" and rec_s["missing"] == "follow",
                   f"status={rec_s['status']}, missing={rec_s['missing']}")
        time.sleep(0.2)
        for pid in ("path-a", "path-b"):
            caps = self.captured(pid, seq_s)
            self.check(f"S4a {pid} 的 Sync 已照常出口(1帧)且无 Follow",
                       [c["message_type"] for c in caps] == ["Sync"],
                       f"实收={[c['message_type'] for c in caps]}")
        # S4b: Follow only (Follow 先到, 无 Sync)
        seq_f = 2405
        self.post("/api/drill/follow-only", {"sequence_id": seq_f, "correction_ns": 777.0})
        rec_f = self.wait_pair(seq_f, status="timeout", timeout=6)
        self.check("S4b 只发Follow_Up -> 配对超时且 missing=sync",
                   rec_f["status"] == "timeout" and rec_f["missing"] == "sync",
                   f"status={rec_f['status']}, missing={rec_f['missing']}")
        time.sleep(0.2)
        for pid in ("path-a", "path-b"):
            caps = self.captured(pid, seq_f)
            pr = self.path_result(rec_f, pid)
            self.check(f"S4b {pid} 孤儿Follow按drop策略不出口", caps == [] and pr["follow_forwarded"] is False,
                       f"实收帧数={len(caps)}, follow_forwarded={pr['follow_forwarded']}, note={pr.get('note')}")
        self.put("/api/config", {"pair_timeout_s": 2.0, "timeout_action": "drop"})
        return {"sync_only_seq": seq_s, "follow_only_seq": seq_f,
                "sync_status": rec_s["status"], "follow_status": rec_f["status"]}

    def s5_external_udp(self, host: str, port: int) -> dict:
        print(f"\n== S5 外部 UDP 客户端: scripts/ptp_drill.py -> {host}:{port} ==")
        seq = 2506
        script = REPO_ROOT / "scripts" / "ptp_drill.py"
        cmd = [sys.executable, str(script), "--host", host, "--port", str(port),
               "--order", "sync-first", "--seq", str(seq), "--gap-ms", "20"]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        print("   client stdout:\n     " + proc.stdout.strip().replace("\n", "\n     "))
        if proc.returncode != 0:
            print("   client stderr: " + proc.stderr.strip())
        self.check("S5 外部 ptp_drill.py 退出码 0", proc.returncode == 0, proc.stderr[-300:])
        rec = self.wait_pair(seq, status="paired", timeout=10)
        self.check("S5 外部 UDP 报文进入引擎并配对", rec is not None and rec["status"] == "paired",
                   f"status={rec['status'] if rec else 'None'}")
        for pid in ("path-a", "path-b"):
            caps = self.wait_captured_types(pid, seq, ["Sync", "Follow_Up"], timeout=8)
            self.check(f"S5 {pid} 收到外部注入对应的转发报文", len(caps) == 2)
        rec = self.wait_settled(seq, timeout=10)
        self.check_correction_chain("S5", seq, rec)
        return {"seq": seq, "client_returncode": proc.returncode}

    # ------------------------------------------------------------ S6 pair timer
    def storm_frames(self, mode: str, count: int, base_seq: int,
                     udp_host: Optional[str], udp_port: int) -> str:
        """缺帧压测: 成批只发 Sync 或只发 Follow_Up(背靠背连发)。"""
        if udp_host:
            cmd = [sys.executable, str(REPO_ROOT / "scripts" / "ptp_drill.py"),
                   "--host", udp_host, "--port", str(udp_port),
                   "--mode", mode, "--count", str(count), "--seq", str(base_seq),
                   "--burst-gap-ms", "0"]
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
            if proc.returncode != 0:
                raise RuntimeError(f"ptp_drill 压测失败: {proc.stderr[-300:]}")
            return "external-udp"
        sys.path.insert(0, str(REPO_ROOT))
        from app.ptp import build_follow_up, build_sync  # noqa: E402

        frames = []
        for i in range(count):
            if mode == "sync-only":
                frames.append(build_sync(sequence_id=base_seq + i).hex())
            else:
                frames.append(build_follow_up(sequence_id=base_seq + i).hex())
        self.post("/api/drill/send-hex", {"frames_hex": frames, "gap_ms": 0})
        return "api-send-hex"

    def pair_timer_stats(self) -> dict:
        return self.get("/api/stats")["pair_timer"]

    def s6_pair_timer(self, udp_host: Optional[str], udp_port: int) -> dict:
        print("\n== S6 配对计时器: 缺帧压测下计时对象有界、合并登记、交错期限、重置 ==")
        via = "external-udp" if udp_host else "api-send-hex"

        # ---- S6a 成批只发 Sync: 集中到期 + 计时对象 <=2 + 期间可查状态/照常转发
        self.put("/api/config", {"pair_timeout_s": 1.5, "timeout_action": "drop"})
        self.post("/api/reset")
        n_sync, base_sync = 40, 6100
        self.storm_frames("sync-only", n_sync, base_sync, udp_host, udp_port)
        ok_pending = self.wait_until(
            lambda: self.pair_timer_stats()["pending_windows"] >= n_sync, timeout=8)
        t = self.pair_timer_stats()
        self.check("S6a 压测期间等待配对的计时任务+回调合计<=2",
                   ok_pending and t["timer_objects_total"] <= 2,
                   f"tasks={t['timer_tasks']} callbacks={t['timer_callbacks']} pending={t['pending_windows']}")
        self.check("S6a 40 个待配对窗口全部登记在册(共享截止堆)",
                   ok_pending and t["pending_windows"] >= n_sync,
                   f"pending_windows={t['pending_windows']}")
        pairs = self.get("/api/pairs?status=awaiting-follow&limit=100")
        self.check("S6a 集中等待期间值班员可查状态(/api/pairs)",
                   pairs["count"] >= n_sync - 2, f"awaiting={pairs['count']}")
        # 压测期间按时配齐的报文两路照常转发
        ok_seq = 6199
        self.post("/api/drill/burst", {"order": "sync-first", "sequence_id": ok_seq, "gap_ms": 10})
        rec_ok = self.wait_pair(ok_seq, status="paired", timeout=8)
        caps_ok = True
        for pid in ("path-a", "path-b"):
            try:
                self.wait_captured_types(pid, ok_seq, ["Sync", "Follow_Up"], timeout=8)
            except RuntimeError:
                caps_ok = False
        self.check("S6a 缺帧压测期间按时配齐的报文两路照常转发",
                   rec_ok["status"] == "paired" and caps_ok)
        # 集中到期
        ok_all = self.wait_until(
            lambda: self.get("/api/stats")["stats"]["timeout"] >= n_sync, timeout=12)
        t = self.pair_timer_stats()
        self.check("S6a 40 对集中到期全部登记缺帧(missing=follow)", ok_all,
                   f"timeout={self.get('/api/stats')['stats']['timeout']}")
        self.check("S6a 20ms 合并登记生效(批次/唤醒远小于对数)",
                   1 <= t["merged_batches"] and t["sweep_batches"] <= 15 and t["wakeups"] <= 30,
                   f"batches={t['sweep_batches']} merged={t['merged_batches']} "
                   f"max_batch={t['max_batch_size']} wakeups={t['wakeups']}")
        self.check("S6a 最长登记滞后有界(<=250ms)且可从 /api/stats 查看",
                   0 < t["max_register_lag_ms"] <= 250.0,
                   f"max_register_lag_ms={t['max_register_lag_ms']}")
        self.check("S6a 登记后计时对象仍<=2且无遗留待配对窗口",
                   t["timer_objects_total"] <= 2 and t["pending_windows"] == 0,
                   f"total={t['timer_objects_total']} pending={t['pending_windows']}")
        rec = self.wait_pair(base_sync, status="timeout", timeout=5)
        caps = self.captured("path-a", base_sync)
        self.check("S6a 缺帧记录 missing=follow, 两路各实收 1 帧 Sync 无 Follow",
                   rec["missing"] == "follow" and [c["message_type"] for c in caps] == ["Sync"],
                   f"missing={rec['missing']} A实收={[c['message_type'] for c in caps]}")

        # ---- S6b 成批只发 Follow_Up: 孤儿缓存集中到期, missing=sync
        n_follow, base_follow = 15, 6300
        self.storm_frames("follow-only", n_follow, base_follow, udp_host, udp_port)
        ok_all = self.wait_until(
            lambda: self.get("/api/stats")["stats"]["timeout"] >= n_sync + n_follow, timeout=12)
        rec = self.wait_pair(base_follow, status="timeout", timeout=5)
        caps = self.captured("path-a", base_follow)
        self.check("S6b 15 个只发 Follow_Up 集中到期 missing=sync 且下游零实收",
                   ok_all and rec["missing"] == "sync" and caps == [],
                   f"missing={rec['missing']} A实收帧数={len(caps)}")

        # ---- S6c 长短期限交错: 截止按首帧入站时配置快照, 互不影响
        self.post("/api/reset")
        self.put("/api/config", {"pair_timeout_s": 0.5})
        self.post("/api/drill/sync-only", {"sequence_id": 6401})
        self.wait_pair(6401, status=None, timeout=5)  # 等首帧入站登记后再改配置
        self.put("/api/config", {"pair_timeout_s": 2.0})
        self.post("/api/drill/sync-only", {"sequence_id": 6402})
        self.wait_pair(6402, status=None, timeout=5)
        self.put("/api/config", {"pair_timeout_s": 0.5})
        self.post("/api/drill/sync-only", {"sequence_id": 6403})
        self.wait_pair(6403, status=None, timeout=5)
        ok_short = self.wait_until(
            lambda: self.pair(6401)["status"] == "timeout" and self.pair(6403)["status"] == "timeout",
            timeout=8)
        self.check("S6c 短超时(0.5s)窗口先到期", ok_short)
        rec_long = self.pair(6402)
        self.check("S6c 长超时(2.0s)窗口不被短窗口提前登记",
                   rec_long["status"] == "awaiting-follow", f"status={rec_long['status']}")
        self.check("S6c 截止按首帧入站时配置快照(0.5/2.0/0.5)",
                   abs(self.pair(6401)["timeout_s"] - 0.5) < 1e-6
                   and abs(self.pair(6402)["timeout_s"] - 2.0) < 1e-6
                   and abs(self.pair(6403)["timeout_s"] - 0.5) < 1e-6,
                   f"t1={self.pair(6401)['timeout_s']} t2={self.pair(6402)['timeout_s']} "
                   f"t3={self.pair(6403)['timeout_s']}")
        ok_long = self.wait_until(lambda: self.pair(6402)["status"] == "timeout", timeout=8)
        self.check("S6c 长窗口按自身截止时刻到期", ok_long)

        # ---- S6d 重置后同号报文按新一轮截止时刻处理
        self.post("/api/reset")
        self.put("/api/config", {"pair_timeout_s": 0.5})
        self.post("/api/drill/sync-only", {"sequence_id": 6401})  # 与 S6c 同号
        rec = self.wait_pair(6401, status=None, timeout=5)
        self.check("S6d reset 后同号报文开新一轮窗口(awaiting-follow)",
                   rec["status"] == "awaiting-follow", f"status={rec['status']}")
        self.check("S6d 新窗口截止剩余时间为正(按新一轮截止时刻)",
                   (rec.get("pair_deadline_remaining_ms") or 0) > 0,
                   f"remaining={rec.get('pair_deadline_remaining_ms')}ms")
        ok = self.wait_until(
            lambda: self.pair(6401)["status"] == "timeout"
            and self.get("/api/stats")["stats"]["timeout"] == 1, timeout=8)
        self.check("S6d 同号报文按新一轮截止到期且只登记一次", ok)
        t = self.pair_timer_stats()
        self.check("S6d reset 后计时统计重新累计且对象<=2",
                   t["timeouts_registered"] == 1 and t["timer_objects_total"] <= 2,
                   f"registered={t['timeouts_registered']} total={t['timer_objects_total']}")

        self.put("/api/config", {"pair_timeout_s": 2.0, "timeout_action": "drop"})
        return {"via": via, "sync_storm": n_sync, "follow_storm": n_follow,
                "pair_timer": t}

    def write_report(self) -> None:
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            pair_timer = self.get("/api/stats")["pair_timer"]
        except Exception:
            pair_timer = None
        report = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "base_url": self.base_url,
            "total_checks": len(self.checks),
            "passed": sum(1 for c in self.checks if c["ok"]),
            "failed": sum(1 for c in self.checks if not c["ok"]),
            "checks": self.checks,
            "scenarios": self.scenarios,
            "pair_timer": pair_timer,
            "residence_snapshot": self.get("/api/residence?limit=50"),
            "paths": self.get("/api/paths"),
        }
        self.report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告已写入 {self.report_path}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    ap.add_argument("--udp-host", default=os.getenv("UDP_HOST", "127.0.0.1"),
                    help="外部 ptp_drill.py 使用的入站主机; 传空字符串可跳过 S5")
    ap.add_argument("--udp-port", type=int, default=int(os.getenv("UDP_PORT", "3190")))
    ap.add_argument("--report", default=os.getenv("REPORT_PATH", str(REPO_ROOT / "data" / "verify-report.json")))
    ap.add_argument("--skip-udp", action="store_true")
    args = ap.parse_args()

    udp_host = None if args.skip_udp or not args.udp_host else args.udp_host
    runner = CheckRunner(args.base_url, Path(args.report))
    try:
        return runner.run(udp_host, args.udp_port, skip_udp=args.skip_udp)
    except Exception as exc:
        print(f"\n核验脚本异常: {type(exc).__name__}: {exc}")
        try:
            runner.write_report()
        except Exception:
            pass
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
