"""港股指数日内成交额累积占比曲线的 MySQL 落库层 (stock.hk_intraday_curve)。

分工:
- 本地 JSON `data/hk_cache/intraday_curve_history.json`: 进程内快速缓存 / 断库兜底,
  只保留最近 20 日窗口;
- MySQL `stock.hk_intraday_curve`: 长期账本, **全部历史保留**, 按
  (index_code, trade_date, seq) 主键幂等 upsert。曲线形状会随月份漂移, 界面只取
  最近 20 日中位, 但库里的每一天都留着 —— 以后把窗口放宽到 63 日、做分月份
  形态对比, 或核对某天的节奏倍数, 都不必重新抓 (东财 trends2 只给最近 5 日)。

连接参数读项目根 `.env` 的 `[mysql]` 段 (与 tools/fill_instruments_from_mysql.py
同源)。任何异常都不向上抛: 落库是增强能力, 不能拖垮看盘接口; 连接失败后
10 分钟内不再重试, 避免每次刷新都白等一次连接超时。
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

SESSION_MINUTES = 330
N_POINTS = SESSION_MINUTES + 1
TABLE = "hk_intraday_curve"
_ROOTS = Path(__file__).resolve().parents  # services -> app -> backend -> 项目根
_ENV_PATH = _ROOTS[3] / ".env"

# 连接失败后的退避: 主机不可达时 connect_timeout 会阻塞好几秒, 不能每次刷新都试
_FAIL_BACKOFF = 600.0
_CONNECT_TIMEOUT = 4.0
_READ_TIMEOUT = 8.0
_WRITE_TIMEOUT = 8.0
_BATCH = 1000

_lock = threading.Lock()
_state: dict[str, Any] = {"fail_until": 0.0, "cfg_mtime": None, "cfg": None}

_DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
  index_code VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  trade_date DATE NOT NULL,
  seq SMALLINT UNSIGNED NOT NULL COMMENT '交易分钟序号 0..330 (09:30=0, 12:00=150, 13:01=151, 16:00=330)',
  cum_share DECIMAL(9,6) NOT NULL COMMENT '该时点累计成交额占全天成交额比例 0..1',
  source VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT 'eastmoney_trends2',
  created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (index_code, trade_date, seq),
  KEY idx_hk_intraday_curve_date (trade_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci
"""


def mysql_config() -> dict[str, str] | None:
    """读项目根 .env 的 [mysql] 段; 缺失返回 None (功能降级为只写本地 JSON)。"""
    try:
        st = _ENV_PATH.stat()
    except OSError:
        return None
    with _lock:
        if _state["cfg_mtime"] == (st.st_mtime, st.st_size):
            return _state["cfg"]
    cfg: dict[str, str] = {}
    in_section = False
    try:
        lines = _ENV_PATH.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("[") and line.endswith("]"):
            in_section = line[1:-1].strip().lower() == "mysql"
            continue
        if in_section and "=" in line:
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.strip()
    if not cfg or ({"host", "port", "user", "pass", "db"} - cfg.keys()):
        cfg = None
    with _lock:
        _state["cfg_mtime"] = (st.st_mtime, st.st_size)
        _state["cfg"] = cfg
    return cfg


def _connect():
    """返回 (conn, None) 或 (None, 错误信息); 处于退避期直接返回 (None, ...)。"""
    cfg = mysql_config()
    if cfg is None:
        return None, "未配置 .env [mysql]"
    with _lock:
        if time.time() < _state["fail_until"]:
            return None, "MySQL 退避中"
    try:
        import pymysql
    except Exception as exc:  # noqa: BLE001 - 可选依赖缺失时静默降级
        logger.debug("hk_curve_store: pymysql 不可用 (%s)", exc)
        return None, "pymysql 未安装"
    try:
        conn = pymysql.connect(
            host=cfg["host"],
            port=int(cfg["port"]),
            user=cfg["user"],
            password=cfg["pass"],
            database=cfg["db"],
            charset="utf8mb4",
            connect_timeout=_CONNECT_TIMEOUT,
            read_timeout=_READ_TIMEOUT,
            write_timeout=_WRITE_TIMEOUT,
            autocommit=True,
        )
    except Exception as exc:  # noqa: BLE001 - 数据库不可用不能影响看盘
        with _lock:
            _state["fail_until"] = time.time() + _FAIL_BACKOFF
        logger.warning("hk_curve_store: 连接 MySQL 失败, %.0fs 内不再重试: %s", _FAIL_BACKOFF, exc)
        return None, str(exc)
    try:
        with conn.cursor() as cur:
            cur.execute(_DDL)
    except Exception as exc:  # noqa: BLE001
        with contextlib.suppress(Exception):
            conn.close()
        with _lock:
            _state["fail_until"] = time.time() + _FAIL_BACKOFF
        logger.warning("hk_curve_store: 建表失败: %s", exc)
        return None, str(exc)
    return conn, None


def load_curve_days(limit_days: int = 20) -> dict[str, dict[str, list[float]]]:
    """读库 → {index_code: {YYYY-MM-DD: [331 点]}} (每个指数只取最近 limit_days 个交易日)。"""
    conn, _ = _connect()
    if conn is None:
        return {}
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT index_code, trade_date, seq, cum_share FROM {TABLE} "
                "ORDER BY index_code, trade_date, seq"
            )
            rows = cur.fetchall()
    except Exception as exc:  # noqa: BLE001
        logger.warning("hk_curve_store: 读取失败: %s", exc)
        return {}
    finally:
        with contextlib.suppress(Exception):
            conn.close()
    by_code: dict[str, dict[str, dict[int, float]]] = {}
    for code, day, seq, share in rows:
        try:
            seq_i = int(seq)
            share_f = float(share)
        except (TypeError, ValueError):
            continue
        if not (0 <= seq_i < N_POINTS):
            continue
        date = day.strftime("%Y-%m-%d") if hasattr(day, "strftime") else str(day)
        by_code.setdefault(str(code), {}).setdefault(date, {})[seq_i] = share_f
    out: dict[str, dict[str, list[float]]] = {}
    for code, per_day in by_code.items():
        keep = sorted(per_day)[-limit_days:] if limit_days > 0 else sorted(per_day)
        clean: dict[str, list[float]] = {}
        for date in keep:
            bucket = per_day[date]
            if len(bucket) < N_POINTS:
                continue  # 残缺日 (写一半/半日市) 不参与中位数
            curve = [0.0] * N_POINTS
            for seq, share in bucket.items():
                curve[seq] = share
            if curve[-1] <= 0:
                continue
            clean[date] = curve
        if clean:
            out[code] = clean
    return out


def save_curve_days(
    days: dict[str, dict[str, list[float]]],
    *,
    source: str = "eastmoney_trends2",
) -> bool:
    """幂等写入若干交易日曲线 (已存在的 (指数, 日期) 用新值覆盖)。返回是否写成功。"""
    rows: list[tuple[str, str, int, float, str]] = []
    for code, per_day in days.items():
        for date, curve in per_day.items():
            if not isinstance(curve, list) or len(curve) != N_POINTS:
                continue
            for seq, share in enumerate(curve):
                try:
                    val = min(1.0, max(0.0, float(share)))
                except (TypeError, ValueError):
                    continue
                rows.append((str(code), str(date), seq, round(val, 6), source))
    if not rows:
        return True
    conn, _ = _connect()
    if conn is None:
        return False
    sql = (
        f"INSERT INTO {TABLE} (index_code, trade_date, seq, cum_share, source) "
        "VALUES (%s, %s, %s, %s, %s) "
        "ON DUPLICATE KEY UPDATE cum_share=VALUES(cum_share), source=VALUES(source)"
    )
    try:
        with conn.cursor() as cur:
            for i in range(0, len(rows), _BATCH):
                cur.executemany(sql, rows[i : i + _BATCH])
    except Exception as exc:  # noqa: BLE001
        with _lock:
            _state["fail_until"] = time.time() + _FAIL_BACKOFF
        logger.warning("hk_curve_store: 写入失败: %s", exc)
        return False
    finally:
        with contextlib.suppress(Exception):
            conn.close()
    return True
