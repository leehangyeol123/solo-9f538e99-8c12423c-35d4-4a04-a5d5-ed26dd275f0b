"""当前生效配置的读取 / 播种。网关只读 current.json，永远不读暂存文件。"""
from __future__ import annotations

import contextlib
import fcntl
import json
import os
from typing import Any

from . import config

# 进程内“最近一次完整配置”兜底：极端情况下 current.json 不可读时，
# 网关仍按最近发布的完整配置响应。
_LAST_GOOD: dict[str, Any] | None = None

# 切换临界区的跨进程锁文件（flock 随 fd 关闭自动释放，进程崩溃也会释放）
_LOCK_PATH = config.STATE_DIR / "switch.lock"


@contextlib.contextmanager
def switch_lock():
    """序列化“校验暂存 → 重建暂存 → os.replace”这段跨进程临界区。

    SQLite 的 IMMEDIATE 写锁保证版本号顺序，但它不保护文件名语义；
    多个发布进程共用同一个 staging.json 名字，必须再用 flock 串行化
    rename 临界区，才能保证每单切换的都是自己提交的正文。
    """
    config.ensure_dirs()
    f = open(_LOCK_PATH, "a+")
    try:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        f.close()


def seed_if_needed() -> None:
    config.ensure_dirs()
    if not config.CURRENT_PATH.exists():
        cfg = {
            "version": 0,
            "request_id": "seed",
            "published_sim": config.START_NOW,
            "disabled": [],
            "routes": config.SEED_ROUTES,
        }
        # 播种直接写 current.json（它本身就是完整配置）
        tmp = config.CURRENT_PATH.with_suffix(".seed.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, config.CURRENT_PATH)


def load_current() -> tuple[dict[str, Any], bool]:
    """返回 (config, from_cache)。"""
    global _LAST_GOOD
    try:
        with open(config.CURRENT_PATH, "r", encoding="utf-8") as f:
            cfg = json.load(f)
        if not isinstance(cfg, dict) or "version" not in cfg:
            raise ValueError("current.json 缺少 version 字段")
        _LAST_GOOD = cfg
        return cfg, False
    except Exception:
        if _LAST_GOOD is not None:
            return _LAST_GOOD, True
        # 最后兜底：内置 v0
        cfg = {
            "version": 0,
            "request_id": "builtin-fallback",
            "disabled": [],
            "routes": config.SEED_ROUTES,
        }
        _LAST_GOOD = cfg
        return cfg, True


def write_staging_bytes(data: bytes) -> None:
    """完整（重）写唯一暂存正文并 fsync；调用方负责持有 switch_lock。"""
    config.ensure_dirs()
    with open(config.STAGING_PATH, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def staging_identity() -> tuple[int | None, bytes | None]:
    """返回暂存文件当前的 (inode, 原始字节)；不存在则 (None, None)。"""
    try:
        st = config.STAGING_PATH.stat()
        with open(config.STAGING_PATH, "rb") as f:
            return st.st_ino, f.read()
    except FileNotFoundError:
        return None, None


def write_current_bytes(data: bytes) -> None:
    """恢复未完成切换时使用：经 staging 原子替换，保持“一份暂存”约束。

    全程持 switch_lock，避免与正常发布的 rename 临界区互相抢名字。
    """
    config.ensure_dirs()
    with switch_lock():
        write_staging_bytes(data)
        os.replace(config.STAGING_PATH, config.CURRENT_PATH)
        _fsync_dir(config.DATA_DIR)


def _fsync_dir(path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass
