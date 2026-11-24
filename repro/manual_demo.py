#!/usr/bin/env python3
"""人工核对用的真实 HTTP 剧本：两单不同清单、都在 before_switch 暂停，
先恢复第一单，核对网关与第一单回执一致；再恢复第二单，核对升版与清单。
最后验证写入失败时网关不受影响。纯 stdlib，用 -I 运行。"""
import json
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:8123"


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            raw = r.read().decode()
            return r.status, dict(r.headers), json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), json.loads(e.read().decode())


def wait(run_id):
    import time
    for _ in range(200):
        st, _, d = call("GET", f"/api/runs/{run_id}")
        r = d["run"]
        if r["status"] in ("paused", "done", "rejected", "failed"):
            return r
        time.sleep(0.1)
    raise RuntimeError("timeout")


def gw(route):
    st, hdr, body = call("GET", "/gw" + route)
    return st, hdr.get("X-Config-Version"), body

call("POST", "/api/admin/reset", {})
call("POST", "/api/lease/acquire", {"holder": "A"})

st, _, d1 = call("POST", "/api/publish", {"holder": "A", "token": 1,
    "request_id": "demo-order-1", "disabled": ["/api/checkout"], "pause_at": "before_switch"})
r1 = wait(d1["run_id"])
st, _, d2 = call("POST", "/api/publish", {"holder": "A", "token": 1,
    "request_id": "demo-order-2", "disabled": ["/api/checkout", "/admin/reload"],
    "pause_at": "before_switch"})
r2 = wait(d2["run_id"])
print("两单暂停：", r1["phase"], r2["phase"])
print("切换前回执查询：", call("GET", "/api/receipts/demo-order-1")[0],
      call("GET", "/api/receipts/demo-order-2")[0], "(均应为 404)")

call("POST", f"/api/runs/{r1['run_id']}/resume", {})
f1 = wait(r1["run_id"])
st, _, rc1 = call("GET", "/api/receipts/demo-order-1")
print("\n恢复第一单后 run:", f1["status"], "| 回执:", rc1["receipt"]["version"],
      rc1["receipt"]["config"]["disabled"])
print("网关 /api/checkout:", gw("/api/checkout")[:2], "(应 503/v1)")
print("网关 /admin/reload:", gw("/admin/reload")[:2], "(应 200/v1 —— 修复前这里会是 503)")
st, _, state = call("GET", "/api/state")
print("current.json:", state["config"]["request_id"], "v" + str(state["config"]["version"]),
      state["config"]["disabled"])

call("POST", f"/api/runs/{r2['run_id']}/resume", {})
f2 = wait(r2["run_id"])
st, _, rc2 = call("GET", "/api/receipts/demo-order-2")
print("\n恢复第二单后 run:", f2["status"], "| 回执:", rc2["receipt"]["version"],
      rc2["receipt"]["config"]["disabled"])
print("网关 /admin/reload:", gw("/admin/reload")[:2], "(应 503/v2)")

st, _, replay = call("POST", "/api/publish", {"holder": "A", "token": 1,
    "request_id": "demo-order-1", "disabled": ["/api/checkout"], "pause_at": "none"})
print("\n同号重发第一单：replayed =", replay.get("replayed"),
      "version =", replay["receipt"]["version"], "(应回放 v1、不升版)")

# 写失败
call("POST", "/api/fault", {"mode": "disk_full"})
st, _, df = call("POST", "/api/publish", {"holder": "A", "token": 1,
    "request_id": "demo-fail", "disabled": ["/health"], "pause_at": "none"})
rf = wait(df["run_id"])
print("\n写入故障单：", rf["status"], rf["reason_code"], "|", rf["reason_detail"][:60])
print("故障期间网关 /health:", gw("/health")[:2], "(应仍 200/v2)")
