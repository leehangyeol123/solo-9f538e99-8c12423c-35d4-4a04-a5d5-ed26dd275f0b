#!/usr/bin/env python3
"""复现串单 bug：同一有效租约，两单都在切换前暂停，只恢复第一单，
网关却按第二单清单响应。两种恢复顺序都测，外加 stage_half 与写失败穿插。

放在 tests/ 外的独立目录，避免与被测代码 import 路径互相干扰；
用 -I 运行，只依赖 stdlib。
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Client:
    def __init__(self, base: str):
        self.base = base

    def call(self, method: str, path: str, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method)
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                raw = resp.read().decode()
                return resp.status, dict(resp.headers), json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            raw = e.read().decode()
            try:
                parsed = json.loads(raw)
            except Exception:
                parsed = {"raw": raw}
            return e.code, dict(e.headers), parsed

    def get(self, p):
        return self.call("GET", p)

    def post(self, p, b=None):
        return self.call("POST", p, b or {})

    def wait_run(self, run_id, timeout=25.0):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            _, _, d = self.get(f"/api/runs/{run_id}")
            last = d["run"]
            if last["status"] in ("paused", "done", "rejected", "failed", "killed", "interrupted"):
                return last
            time.sleep(0.1)
        raise AssertionError(f"timeout {run_id}: {last}")


class Server:
    def __init__(self):
        self.tmp = tempfile.mkdtemp(prefix="drill-repro-")
        self.data = Path(self.tmp) / "config"
        self.state = Path(self.tmp) / "state"
        self.data.mkdir()
        self.state.mkdir()
        self.port = free_port()
        self.log = open(Path(self.tmp) / "server.log", "ab")
        env = dict(os.environ)
        env.update({
            "DRILL_DATA_DIR": str(self.data),
            "DRILL_STATE_DIR": str(self.state),
            "DRILL_PORT": str(self.port),
            "DRILL_LEASE_TTL": "30",
            "PYTHONPATH": str(ROOT),
        })
        self.proc = subprocess.Popen(
            [sys.executable, str(ROOT / "app.py")],
            cwd=str(ROOT), env=env, stdout=self.log,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
        self.c = Client(f"http://127.0.0.1:{self.port}")
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                if self.c.get("/api/health")[0] == 200:
                    return
            except Exception:
                pass
            time.sleep(0.2)
        raise RuntimeError("server failed to start")

    def stop(self):
        try:
            self.c.post("/api/admin/reset", {})
        except Exception:
            pass
        try:
            os.killpg(self.proc.pid, signal.SIGTERM)
            self.proc.wait(timeout=5)
        except Exception:
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except Exception:
                pass
        self.log.close()


def gw(c, route):
    st, hdr, body = c.get("/gw" + route)
    return st, hdr.get("X-Config-Version"), body


def main() -> int:
    s = Server()
    c = s.c
    failures = []

    def expect(name, cond, detail=""):
        print(("PASS " if cond else "FAIL ") + name + (" :: " + detail if detail and not cond else ""))
        if not cond:
            failures.append(name)

    try:
        # ---- 场景 1：before_switch，两单同租约，只恢复第一单 ----
        c.post("/api/admin/reset", {})
        time.sleep(0.3)
        c.post("/api/lease/acquire", {"holder": "A"})

        list1 = ["/api/checkout"]
        list2 = ["/api/checkout", "/admin/reload"]

        st, _h, d = c.post("/api/publish", {
            "holder": "A", "token": 1, "request_id": "req-order-1",
            "disabled": list1, "pause_at": "before_switch"})
        r1 = c.wait_run(d["run_id"])
        expect("order1 paused before_switch", r1["status"] == "paused" and r1["phase"] == "before_switch")

        st, _h, d = c.post("/api/publish", {
            "holder": "A", "token": 1, "request_id": "req-order-2",
            "disabled": list2, "pause_at": "before_switch"})
        r2 = c.wait_run(d["run_id"])
        expect("order2 paused before_switch", r2["status"] == "paused" and r2["phase"] == "before_switch")

        # 切换前查不到成功回执
        st1, _, _ = c.get("/api/receipts/req-order-1")
        st2, _, _ = c.get("/api/receipts/req-order-2")
        expect("no receipt before switch (both 404)", st1 == 404 and st2 == 404, f"{st1},{st2}")

        # 网关仍按 v0
        st, ver, _ = gw(c, "/api/checkout")
        expect("gateway still v0/200 while paused", st == 200 and ver == "0", f"{st}/{ver}")

        # 只恢复第一单
        c.post(f"/api/runs/{r1['run_id']}/resume", {})
        fin1 = c.wait_run(r1["run_id"])
        expect("order1 done after resume", fin1["status"] == "done", fin1["status"])

        # 第一单的回执版本
        st, _, rc = c.get("/api/receipts/req-order-1")
        receipt_v = rc["receipt"]["version"]
        receipt_disabled = rc["receipt"]["config"]["disabled"]
        expect("order1 receipt is its own list",
               receipt_disabled == list1, json.dumps(receipt_disabled, ensure_ascii=False))

        # 网关必须按第一单清单响应
        st_co, ver_co, _ = gw(c, "/api/checkout")
        st_rl, ver_rl, _ = gw(c, "/admin/reload")
        expect("checkout 503 at receipt version",
               st_co == 503 and ver_co == str(receipt_v), f"{st_co}/{ver_co} vs v{receipt_v}")
        expect("admin/reload still 200 (order1 list) — BUG SCENARIO",
               st_rl == 200 and ver_rl == str(receipt_v), f"{st_rl}/{ver_rl} vs v{receipt_v}")

        cfg = c.get("/api/state")[2]["config"]
        expect("current.json disabled == order1 list",
               cfg["disabled"] == list1 and cfg["version"] == receipt_v,
               json.dumps(cfg.get("disabled"), ensure_ascii=False))
        expect("current.json request_id == order1", cfg["request_id"] == "req-order-1", cfg.get("request_id", ""))

        # 再恢复第二单：它应发布自己的清单，再升一版
        c.post(f"/api/runs/{r2['run_id']}/resume", {})
        fin2 = c.wait_run(r2["run_id"])
        expect("order2 done after resume", fin2["status"] == "done", fin2["status"])
        st, _, rc2 = c.get("/api/receipts/req-order-2")
        v2 = rc2["receipt"]["version"]
        expect("order2 receipt is its own list and version bumped",
               rc2["receipt"]["config"]["disabled"] == list2 and v2 == receipt_v + 1,
               f"v={v2} disabled={rc2['receipt']['config']['disabled']}")
        st_rl, ver_rl, _ = gw(c, "/admin/reload")
        expect("admin/reload now 503 at v2", st_rl == 503 and ver_rl == str(v2), f"{st_rl}/{ver_rl}")
        st_co, ver_co, _ = gw(c, "/api/checkout")
        expect("checkout still 503 at v2", st_co == 503 and ver_co == str(v2), f"{st_co}/{ver_co}")

        # ---- 场景 2：反向恢复顺序（先恢复第二单，再恢复第一单）----
        c.post("/api/admin/reset", {})
        time.sleep(0.3)
        c.post("/api/lease/acquire", {"holder": "A"})
        st, _h, d = c.post("/api/publish", {
            "holder": "A", "token": 1, "request_id": "req-r-order-1",
            "disabled": list1, "pause_at": "before_switch"})
        rr1 = c.wait_run(d["run_id"])
        st, _h, d = c.post("/api/publish", {
            "holder": "A", "token": 1, "request_id": "req-r-order-2",
            "disabled": list2, "pause_at": "before_switch"})
        rr2 = c.wait_run(d["run_id"])

        c.post(f"/api/runs/{rr2['run_id']}/resume", {})
        f2 = c.wait_run(rr2["run_id"])
        expect("[reverse] order2 done", f2["status"] == "done", f2["status"])
        st, _, rc = c.get("/api/receipts/req-r-order-2")
        expect("[reverse] order2 receipt is list2",
               rc["receipt"]["config"]["disabled"] == list2)
        st, ver, _ = gw(c, "/admin/reload")
        expect("[reverse] gateway matches order2 (reload 503)",
               st == 503 and ver == str(rc["receipt"]["version"]), f"{st}/{ver}")

        c.post(f"/api/runs/{rr1['run_id']}/resume", {})
        f1 = c.wait_run(rr1["run_id"])
        expect("[reverse] order1 done", f1["status"] == "done", f1["status"])
        st, _, rc1 = c.get("/api/receipts/req-r-order-1")
        expect("[reverse] order1 receipt is list1 and version bumped",
               rc1["receipt"]["config"]["disabled"] == list1
               and rc1["receipt"]["version"] == rc["receipt"]["version"] + 1)
        st, ver, body = gw(c, "/admin/reload")
        expect("[reverse] gateway now matches order1 (reload 200)",
               st == 200 and ver == str(rc1["receipt"]["version"]), f"{st}/{ver}")
        st, ver, _ = gw(c, "/api/checkout")
        expect("[reverse] checkout still 503", st == 503 and ver == str(rc1["receipt"]["version"]), f"{st}/{ver}")

        # ---- 场景 3：stage_half 暂停 + 另一单穿插 + 写失败 ----
        c.post("/api/admin/reset", {})
        time.sleep(0.3)
        c.post("/api/lease/acquire", {"holder": "A"})
        st, _h, d = c.post("/api/publish", {
            "holder": "A", "token": 1, "request_id": "req-half-1",
            "disabled": list1, "pause_at": "stage_half"})
        h1 = c.wait_run(d["run_id"])
        expect("[half] order1 paused stage_half with open fd",
               h1["status"] == "paused" and h1["phase"] == "stage_half")

        # 另一单写失败（不能碰 current，也不能影响暂停单）
        c.post("/api/fault", {"mode": "disk_full"})
        st, _h, d = c.post("/api/publish", {
            "holder": "A", "token": 1, "request_id": "req-half-fail",
            "disabled": list2, "pause_at": "none"})
        ff = c.wait_run(d["run_id"])
        expect("[half] interleaved write failure -> failed",
               ff["status"] == "failed" and ff["reason_code"] == "write_failed", ff["status"])
        st, ver, _ = gw(c, "/api/checkout")
        expect("[half] gateway still v0 after write failure", st == 200 and ver == "0", f"{st}/{ver}")

        # 再来一单成功穿插（暂停单仍挂着、fd 仍打开）
        st, _h, d = c.post("/api/publish", {
            "holder": "A", "token": 1, "request_id": "req-half-2",
            "disabled": list2, "pause_at": "none"})
        h2 = c.wait_run(d["run_id"])
        expect("[half] interleaved order2 done", h2["status"] == "done", h2["status"])
        st, _, rc2 = c.get("/api/receipts/req-half-2")
        expect("[half] order2 receipt is list2", rc2["receipt"]["config"]["disabled"] == list2)
        st, ver, _ = gw(c, "/admin/reload")
        expect("[half] gateway follows order2 while order1 paused",
               st == 503 and ver == str(rc2["receipt"]["version"]), f"{st}/{ver}")

        # 恢复暂停单：它必须发布自己的 list1，再升一版，覆盖回来
        c.post(f"/api/runs/{h1['run_id']}/resume", {})
        h1f = c.wait_run(h1["run_id"])
        expect("[half] order1 resumes and done", h1f["status"] == "done", h1f["status"])
        st, _, rc1 = c.get("/api/receipts/req-half-1")
        expect("[half] order1 receipt is list1 and is a new version",
               rc1["receipt"]["config"]["disabled"] == list1
               and rc1["receipt"]["version"] == rc2["receipt"]["version"] + 1,
               json.dumps(rc1["receipt"]["config"]["disabled"], ensure_ascii=False))
        st, ver, _ = gw(c, "/admin/reload")
        expect("[half] after order1 resume, reload re-enabled 200 at new version",
               st == 200 and ver == str(rc1["receipt"]["version"]), f"{st}/{ver}")
        st, ver, _ = gw(c, "/api/checkout")
        expect("[half] checkout 503 at new version", st == 503 and ver == str(rc1["receipt"]["version"]), f"{st}/{ver}")

        # 磁盘槽位：至多 current + staging 两个命名正文
        disk = c.get("/api/state")[2]["disk"]
        expect("[half] slot invariant holds", disk["slot_invariant_ok"], str(disk.get("unexpected_files")))
        named_bodies = [f["name"] for f in disk["named_files"] if f["is_body"]]
        expect("[half] only current/staging named bodies",
               set(named_bodies) <= {"current.json", "staging.json"}, str(named_bodies))

        # ---- 场景 4：已生效单同号重发，不升版、回放原回执 ----
        st, _h, d = c.post("/api/publish", {
            "holder": "A", "token": 1, "request_id": "req-half-2",
            "disabled": list2, "pause_at": "none"})
        expect("[replay] same-id resend returns replayed receipt",
               st == 200 and d.get("replayed") is True
               and d["receipt"]["version"] == rc2["receipt"]["version"], str(d)[:200])
        maxv = max(v["version"] for v in c.get("/api/state")[2]["versions"])
        expect("[replay] no version bump", maxv == rc1["receipt"]["version"], str(maxv))

    finally:
        s.stop()

    print("\n" + ("=" * 60))
    if failures:
        print(f"{len(failures)} FAILURES:")
        for f in failures:
            print(" - " + f)
        return 1
    print("ALL SCENARIOS PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
