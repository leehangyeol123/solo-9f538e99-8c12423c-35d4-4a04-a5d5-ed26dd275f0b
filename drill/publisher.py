"""独立“发布端”进程：每次发布由 Flask 拉起一个新的 Python 子进程。

它有独立 PID / 文件描述符 / 内存，可以被真实地 SIGSTOP（暂停）、
SIGCONT（恢复）、SIGKILL（中断），从而让演练接近真实的旧进程 / 备用进程接管。

阶段：
    starting
      → lease_check（第一次 fencing）
      → staging（unlink 旧暂存 → 新建 staging.json → 写一半 → 【暂停点1】）
      → switch_pending（暂存完整，【暂停点2：切换已发起但未生效】）
      → 切换临界区（持有 SQLite IMMEDIATE 写锁 + 跨进程 flock）：
          幂等回执 → 最终 fencing → 分配下一版 → 校验/重建“属于本单”的
          暂存 inode/正文 → os.replace 原子切换 → 同事务写版本与回执 → COMMIT
      → 【暂停点3：已生效但未回包】
      → done

防串单要点：
* 每单记录自己打开的 staging.json inode；切换前若发现该名字已被别的
  发布 unlink/重建（inode 不符或正文不是本单的提交内容），就在 flock
  临界区内用本单正文重建，绝不 os.replace 别人的暂存；
* 版本号分配、文件切换、回执落库在同一个 IMMEDIATE 事务里，SQLite 写锁
  把各单的切换完全串行化，因此切换顺序 == 版本顺序，版本不可能倒退，
  且回执在切换完成前对外不可见（切换后才查得到该单的成功回执）。

任何 fencing 失败都在改动 current.json 之前拒绝；网关始终只读 current.json。
"""
from __future__ import annotations

import argparse
import errno
import json
import os
import signal
import sys
import time
import traceback
from typing import Any

# 允许 `python /path/to/drill/publisher.py` 与 `python -m drill.publisher`
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from drill import config, configstore, db, lease  # noqa: E402


class FenceDenied(Exception):
    pass


class StagingTampered(Exception):
    """切换前发现暂存正文不属于本单且无法安全重建。"""
    pass


class InjectedWriteError(Exception):
    pass


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    return p.parse_args()


class Publisher:
    def __init__(self, run_id: str):
        self.run_id = run_id
        self.con = db.connect()
        row = self.con.execute(
            "SELECT * FROM publish_runs WHERE run_id=?", (run_id,)
        ).fetchone()
        if row is None:
            raise SystemExit(f"run {run_id} 不存在")
        self.run = dict(row)
        self.request_id = self.run["request_id"]
        self.holder = self.run["holder"]
        self.token = int(self.run["token"])
        self.disabled = json.loads(self.run["disabled_json"] or "[]")
        self.pause_at = self.run["pause_at"] or "none"
        self.staging_fd: int | None = None
        self.staging_inode: int | None = None
        self.bytes_total = 0
        self.bytes_written = 0

    # ---------- run / event helpers ----------

    def update(self, **fields: Any) -> None:
        if not fields:
            return
        fields["updated_real"] = time.time()
        cols = ", ".join(f"{k}=?" for k in fields)
        vals = list(fields.values()) + [self.run_id]
        self.con.execute(f"UPDATE publish_runs SET {cols} WHERE run_id=?", vals)

    def event(self, kind: str, message: str, level: str = "info") -> None:
        db.log_event(
            self.con, kind, message, level=level,
            holder=self.holder, request_id=self.request_id,
        )

    def pause_here(self, phase: str, message: str) -> None:
        """把任务置为 paused 并真实 SIGSTOP 自己；收到 SIGCONT 后继续。"""
        self.update(phase=phase, status="paused")
        self.event("publish_paused", message, level="warn")
        print(f"[publisher {os.getpid()}] PAUSED at {phase}: {message}", flush=True)
        os.kill(os.getpid(), signal.SIGSTOP)
        # —— 被 SIGCONT 唤醒 ——
        self.update(status="running")
        db.log_event(
            self.con, "publish_resumed",
            f"{self.holder} 的发布从 {phase} 恢复（run={self.run_id[:8]}）",
            holder=self.holder, request_id=self.request_id,
        )
        print(f"[publisher {os.getpid()}] RESUMED at {phase}", flush=True)

    def terminate_run(self, status: str, code: str, detail: str, level: str = "error") -> int:
        try:
            if self.staging_fd is not None:
                os.close(self.staging_fd)
                self.staging_fd = None
        except OSError:
            pass
        self.update(status=status, phase=status, reason_code=code, reason_detail=detail)
        self.event("publish_terminal", f"{status}: {detail}", level=level)
        print(f"[publisher {os.getpid()}] {status}: {code} {detail}", flush=True)
        return 2 if status == "rejected" else 3

    # ---------- main state machine ----------

    def run_publish(self) -> int:
        self.update(pid=os.getpid(), phase="starting", status="running")
        print(
            f"[publisher {os.getpid()}] run={self.run_id} req={self.request_id} "
            f"holder={self.holder} token={self.token} pause_at={self.pause_at}",
            flush=True,
        )

        # 0) 同号回执已存在：直接回放原回执，绝不升版
        row = self.con.execute(
            "SELECT * FROM receipts WHERE request_id=?", (self.request_id,)
        ).fetchone()
        if row is not None:
            body = json.loads(row["body_json"])
            self.update(phase="done", status="done", reason_code="replayed_receipt")
            self.event(
                "publish_replay",
                f"同号请求 {self.request_id} 已有回执 v{row['version']}，直接回放，不升版",
                level="success",
            )
            print(f"[publisher] REPLAY v{row['version']}", flush=True)
            print("RECEIPT " + json.dumps(body, ensure_ascii=False), flush=True)
            return 0

        # 1) 第一次 fencing
        ok, why, _ = lease.fence_check(self.con, self.holder, self.token)
        if not ok:
            return self.terminate_run("rejected", "fence_denied", why, level="deny")

        # 2) 基于最近完整配置构造新配置
        current, from_cache = configstore.load_current()
        if from_cache:
            self.event("gateway_cache", "发布端读取 current.json 失败，使用了内存兜底副本", level="warn")
        cur_version = int(current.get("version", 0))
        new_version = cur_version + 1

        known_order = [r["path"] for r in config.SEED_ROUTES]
        disabled = sorted(set(self.disabled), key=lambda p: known_order.index(p) if p in known_order else 999)
        new_cfg: dict[str, Any] = {
            "version": new_version,
            "request_id": self.request_id,
            "holder": self.holder,
            "token": self.token,
            "published_sim": db.sim_now(self.con),
            "disabled": disabled,
            "routes": current.get("routes", config.SEED_ROUTES),
        }
        payload = json.dumps(new_cfg, ensure_ascii=False, indent=2).encode("utf-8")
        self.bytes_total = len(payload)
        self.update(bytes_total=self.bytes_total, phase="staging")

        # 3) 准备唯一的暂存正文：先 unlink 旧名字。
        #    若旧发布进程仍暂停并持有该 inode，它就变成“已删除但仍打开”的文件。
        try:
            if config.STAGING_PATH.exists() or os.path.lexists(config.STAGING_PATH):
                os.unlink(config.STAGING_PATH)
        except FileNotFoundError:
            pass

        fault = db.kv_get(self.con, "fault_next_write", "") or ""
        if fault:
            db.kv_set(self.con, "fault_next_write", "")
            self.event("fault_armed", f"已消费写入故障注入：{fault}", level="warn")

        fd = os.open(
            str(config.STAGING_PATH),
            os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
            0o644,
        )
        self.staging_fd = fd
        # 记录本单自己创建的暂存 inode：之后即使别的发布 unlink 了这个名字
        # 并重建新 inode，本单也能在切换前识别出“名字下的正文已不是我的”。
        self.staging_inode = os.fstat(fd).st_ino
        self.update(staging_path=str(config.STAGING_PATH),
                    staging_inode=self.staging_inode)

        mid = max(1, len(payload) // 2)
        try:
            if fault in ("disk_full", "io_error"):
                code = errno.ENOSPC if fault == "disk_full" else errno.EIO
                name = errno.errorcode.get(code, "FAULT")
                raise OSError(code, f"[{name}] {os.strerror(code)}（演练注入）")

            written = os.write(fd, payload[:mid])
            self.bytes_written = written
            os.fsync(fd)  # 让“写了一半”的大小真实落盘可见
            self.update(bytes_written=self.bytes_written)

            # 暂停点 1：暂存写到一半，fd 仍然打开
            if self.pause_at == "stage_half":
                self.pause_here(
                    "stage_half",
                    f"已写入前半 {self.bytes_written}/{self.bytes_total} 字节，"
                    f"staging.json 的 fd={fd} 保持打开，进程暂停",
                )

            rest = payload[mid:]
            while rest:
                n = os.write(fd, rest)
                self.bytes_written += n
                rest = rest[n:]
            os.fsync(fd)
            os.close(fd)
            self.staging_fd = None
            self.update(bytes_written=self.bytes_written, phase="staged")
        except OSError as exc:
            # 写入失败：保留（可能只写了一半的）staging.json 作为唯一暂存正文，
            # 绝不动 current.json —— 网关继续按最近完整配置响应。
            return self.terminate_run(
                "failed", "write_failed",
                f"暂存写入失败：{exc.__class__.__name__}: {exc}",
            )

        # 4) 暂停点 2：切换已发起但未生效（rename/replace 尚未执行）
        self.update(phase="before_switch")
        if self.pause_at == "before_switch":
            self.pause_here(
                "before_switch",
                "暂存正文已完整并 fsync；切换意图已记录，但 os.replace 尚未执行，"
                "网关仍读取旧 current.json。进程暂停",
            )

        # 5) 切换临界区：fencing + 版本 + 防串单校验/重建 + 原子换入 + 回执，
        #    SQLite IMMEDIATE 写锁与 flock 共同保证切换被全局串行化。
        try:
            final_cfg, receipt = self.perform_switch(new_cfg, payload)
        except FenceDenied as exc:
            return self.terminate_run("rejected", "fence_denied", str(exc), level="deny")
        except StagingTampered as exc:
            return self.terminate_run("failed", "staging_tampered", str(exc))

        # 6) 暂停点 3：已生效、回执已落库，但还没“回包”
        self.update(phase="effective_no_response")
        if self.pause_at == "effective_no_response":
            self.pause_here(
                "effective_no_response",
                f"v{receipt['version']} 已生效且回执已写 SQLite，但响应尚未返回；"
                f"此刻可强杀发布端，同号重发必须回放本原回执",
            )

        body = receipt
        self.update(phase="done", status="done", reason_code="")
        print("RECEIPT " + json.dumps(body, ensure_ascii=False), flush=True)
        print(f"[publisher {os.getpid()}] DONE v{receipt['version']}", flush=True)
        return 0

    # ---------- 切换临界区 ----------

    def perform_switch(
        self, candidate_cfg: dict[str, Any], payload: bytes
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """完整的“切换 + 落库”临界区，正常路径返回 (最终配置, 回执)。

        顺序（SQLite 写锁全程持有，期间不暂停）：
          BEGIN IMMEDIATE
            → 同号回执回放（不升版、不动文件）
            → 最终 fencing
            → 分配下一个版本号
            → flock 内校验暂存 inode/正文归属，必要时用本单正文重建
            → os.replace 原子切换 current.json
            → versions + receipts 同事务写入（回执此刻才对外可见）
          COMMIT
        """
        con = self.con
        con.execute("BEGIN IMMEDIATE")
        try:
            # 5.1 同号回执已存在：直接回放，绝不升版、绝不碰 current.json
            row = con.execute(
                "SELECT * FROM receipts WHERE request_id=?", (self.request_id,)
            ).fetchone()
            if row is not None:
                body = json.loads(row["body_json"])
                con.execute("ROLLBACK")
                self.update(phase="done", status="done", reason_code="replayed_receipt")
                self.event(
                    "publish_replay",
                    f"同号请求 {self.request_id} 已有回执 v{row['version']}，直接回放，不升版",
                    level="success",
                )
                print(f"[publisher] REPLAY v{row['version']}", flush=True)
                print("RECEIPT " + json.dumps(body, ensure_ascii=False), flush=True)
                return body.get("config", candidate_cfg), body

            # 5.2 最终 fencing：暂停期间租约过期 / 被接管都在这里被挡住
            ok, why, _ = lease.fence_check(con, self.holder, self.token)
            if not ok:
                raise FenceDenied(why)

            # 5.3 在写锁内分配版本号：切换顺序 == 版本顺序，版本单调不倒退
            next_v_row = con.execute(
                "SELECT COALESCE(MAX(version), 0) + 1 AS v FROM versions"
            ).fetchone()
            next_v = int(next_v_row["v"])
            candidate_cfg["version"] = next_v
            candidate_cfg["published_sim"] = db.sim_now(con)
            payload = json.dumps(candidate_cfg, ensure_ascii=False, indent=2).encode("utf-8")

            # 5.4 flock 临界区：确认暂存仍是“本单的正文”，否则用本单提交内容重建。
            #     重建后仍对不上 inode 说明有异常写者在抢名字，放弃本次切换。
            with configstore.switch_lock():
                live_inode, live_bytes = configstore.staging_identity()
                if live_inode != self.staging_inode or live_bytes != payload:
                    self.event(
                        "staging_rebuilt",
                        f"切换前发现 staging.json 已不是本单暂存"
                        f"（记录 inode={self.staging_inode}，当前 inode={live_inode}），"
                        f"用本单 {self.request_id} 的提交正文重建后再切换",
                        level="warn",
                    )
                    configstore.write_staging_bytes(payload)
                    check_inode, check_bytes = configstore.staging_identity()
                    if check_bytes != payload:
                        raise StagingTampered(
                            f"暂存重建后仍与本单提交不一致（inode {check_inode}），"
                            f"为避免串单已中止切换，current.json 未改动"
                        )
                    self.staging_inode = check_inode
                    self.update(staging_inode=check_inode)

                # 5.5 原子切换 —— 对网关来说配置在此刻生效
                os.replace(config.STAGING_PATH, config.CURRENT_PATH)
                configstore._fsync_dir(config.DATA_DIR)

            # 5.6 版本与回执在同一事务落库；COMMIT 后外部才能查到该单成功回执，
            #     而此时 current.json 已经是同一版正文，路由状态/版本头与回执一致。
            cfg_json = json.dumps(candidate_cfg, ensure_ascii=False)
            now_real = time.time()
            con.execute(
                "INSERT INTO versions(version, request_id, holder, token, config_json, "
                "applied, created_sim, created_real) VALUES(?, ?, ?, ?, ?, 1, ?, ?)",
                (next_v, self.request_id, self.holder, self.token, cfg_json,
                 candidate_cfg["published_sim"], now_real),
            )
            body = {
                "request_id": self.request_id,
                "version": next_v,
                "holder": self.holder,
                "token": self.token,
                "config": candidate_cfg,
                "committed_real": now_real,
            }
            body_json = json.dumps(body, ensure_ascii=False)
            con.execute(
                "INSERT INTO receipts(request_id, version, holder, token, body_json, "
                "recovered, created_sim, created_real) VALUES(?, ?, ?, ?, ?, 0, ?, ?)",
                (self.request_id, next_v, self.holder, self.token, body_json,
                 candidate_cfg["published_sim"], now_real),
            )
            con.execute("COMMIT")
            self.event(
                "publish_effective",
                f"current.json 已原子切换到 v{next_v}（请求 {self.request_id}）",
                level="success",
            )
            return candidate_cfg, body
        except FenceDenied:
            con.execute("ROLLBACK")
            raise
        except StagingTampered:
            con.execute("ROLLBACK")
            raise
        except Exception:
            con.execute("ROLLBACK")
            raise


def recover() -> dict[str, Any]:
    """发布端重启后的恢复：认回租约 / token，核对版本与卷正文，清理失联任务。

    新状态机下版本与回执在同一事务、且在 os.replace 之后才 COMMIT，因此
    “库里有版本而文件没换”的窗口只剩一种崩溃形态：replace 已完成、
    COMMIT 未完成（进程被 SIGKILL / 掉电）。此时 current.json 的版号会
    高于 SQLite，恢复时以 current.json 为准补录 versions / receipts
    （recovered=1），保证版本不倒退、同号重发仍能拿回回执。
    """
    report: dict[str, Any] = {
        "recovered_runs": [], "pending_switches": [], "backfilled": [],
        "skipped_stale": [], "lease": None,
    }
    with db.session() as con:
        now = db.sim_now(con)
        row = con.execute("SELECT * FROM lease WHERE id=1").fetchone()
        if row:
            d = dict(row)
            d["active"] = d["expires_at"] > now
            d["remaining"] = max(0, d["expires_at"] - now)
            report["lease"] = d

        # 1) 兼容旧状态机：applied=0 的行按版本升序补切换（单调保护，不回退 current）
        pending = con.execute(
            "SELECT version, request_id, holder, token, config_json, created_sim "
            "FROM versions WHERE applied=0 ORDER BY version"
        ).fetchall()
        for v in pending:
            cfg = json.loads(v["config_json"])
            cur, _ = configstore.load_current()
            if int(cur.get("version", 0)) >= int(v["version"]):
                report["skipped_stale"].append(
                    {"version": v["version"], "request_id": v["request_id"]}
                )
            else:
                configstore.write_current_bytes(
                    json.dumps(cfg, ensure_ascii=False, indent=2).encode("utf-8")
                )
                report["pending_switches"].append(
                    {"version": v["version"], "request_id": v["request_id"]}
                )
            con.execute("UPDATE versions SET applied=1 WHERE version=?", (v["version"],))
            # 旧行可能已带回执（新代码不会产生这种组合）；没有则补一份恢复回执
            exists = con.execute(
                "SELECT 1 FROM receipts WHERE request_id=?", (v["request_id"],)
            ).fetchone()
            if exists is None:
                now_real = time.time()
                body = {
                    "request_id": v["request_id"],
                    "version": int(v["version"]),
                    "holder": v["holder"],
                    "token": int(v["token"]),
                    "config": cfg,
                    "committed_real": now_real,
                    "recovered": True,
                }
                con.execute(
                    "INSERT OR IGNORE INTO receipts(request_id, version, holder, token, "
                    "body_json, recovered, created_sim, created_real) "
                    "VALUES(?, ?, ?, ?, ?, 1, ?, ?)",
                    (v["request_id"], int(v["version"]), v["holder"], int(v["token"]),
                     json.dumps(body, ensure_ascii=False), v["created_sim"], now_real),
                )

        # 2) 新状态机的崩溃核对：current.json 比库里新 → 以卷正文回填版本 / 回执
        current, from_cache = configstore.load_current()
        cur_v = int(current.get("version", 0))
        db_v_row = con.execute("SELECT COALESCE(MAX(version), 0) AS v FROM versions").fetchone()
        db_v = int(db_v_row["v"])
        if not from_cache and cur_v > db_v:
            cfg_json = json.dumps(current, ensure_ascii=False)
            now_real = time.time()
            sim = int(current.get("published_sim", db.sim_now(con)))
            request_id = str(current.get("request_id", f"recovered-v{cur_v}"))
            holder = str(current.get("holder", "unknown"))
            token = int(current.get("token", 0))
            con.execute(
                "INSERT OR IGNORE INTO versions(version, request_id, holder, token, "
                "config_json, applied, created_sim, created_real) "
                "VALUES(?, ?, ?, ?, ?, 1, ?, ?)",
                (cur_v, request_id, holder, token, cfg_json, sim, now_real),
            )
            body = {
                "request_id": request_id,
                "version": cur_v,
                "holder": holder,
                "token": token,
                "config": current,
                "committed_real": now_real,
                "recovered": True,
            }
            con.execute(
                "INSERT OR IGNORE INTO receipts(request_id, version, holder, token, "
                "body_json, recovered, created_sim, created_real) "
                "VALUES(?, ?, ?, ?, ?, 1, ?, ?)",
                (request_id, cur_v, holder, token,
                 json.dumps(body, ensure_ascii=False), sim, now_real),
            )
            report["backfilled"].append({"version": cur_v, "request_id": request_id})
            db.log_event(
                con, "recover_backfill",
                f"检测到 current.json v{cur_v} 已切换但事务未提交（崩溃窗口），"
                f"已按卷正文补录版本与回执（请求 {request_id}）",
                level="warn", holder=holder, request_id=request_id,
            )

        # 3) 失联的 running/paused 任务：pid 已死就标记 interrupted
        runs = con.execute(
            "SELECT run_id, pid, request_id, holder, phase, status FROM publish_runs "
            "WHERE status IN ('running','paused','queued')"
        ).fetchall()
        for r in runs:
            alive = False
            if r["pid"]:
                try:
                    os.kill(int(r["pid"]), 0)
                    alive = True
                except (ProcessLookupError, PermissionError):
                    alive = False
            if not alive:
                con.execute(
                    "UPDATE publish_runs SET status='interrupted', phase='interrupted', "
                    "reason_code=COALESCE(reason_code,'publisher_gone'), "
                    "reason_detail=COALESCE(reason_detail, ?), updated_real=? "
                    "WHERE run_id=?",
                    (f"发布端进程已不存在（重启恢复，run={r['run_id'][:8]}）", time.time(), r["run_id"]),
                )
                report["recovered_runs"].append(r["run_id"])

        db.log_event(
            con, "publisher_recover",
            f"发布端恢复完成：租约={row['holder'] if row else '无'} "
            f"token={row['token'] if row else '-'}，卷内 v{cur_v} / 库内 v{db_v}，"
            f"补切换 {len(report['pending_switches'])} 个，崩溃补录 {len(report['backfilled'])} 个，"
            f"失联任务 {len(report['recovered_runs'])} 个",
            level="success",
            holder=row["holder"] if row else None,
        )
    return report


def main() -> int:
    args = parse_args()
    db.init_db()
    configstore.seed_if_needed()
    pub = Publisher(args.run_id)
    try:
        return pub.run_publish()
    except Exception as exc:  # noqa: BLE001 - 演练工具：任何异常都落库可见
        detail = f"{exc.__class__.__name__}: {exc}\n{traceback.format_exc(limit=4)}"
        try:
            code = pub.terminate_run("failed", "unexpected_error", detail)
            print(detail, file=sys.stderr, flush=True)
            return code
        except Exception:
            print(detail, file=sys.stderr, flush=True)
            return 1


if __name__ == "__main__":
    raise SystemExit(main())
