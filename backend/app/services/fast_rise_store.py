"""速涨事件 MySQL 落库层 (stock.fast_rise_event)。

三个市场 (cn / hk / us) 的速涨信号共用一张表, 按 (market, trade_date, ts_ms, symbol)
唯一键幂等写入: 同一轮重试、进程重启后从当日 JSON 状态补写都不会产生重复行。

为什么入库: 页面只展示「当日」事件 (JSON 状态按日覆盖, 最多 60 条), 无法做
跨日统计与回测。落库后保留全部历史, 每条记录自带触发时的现价、1 分钟窗口涨幅、
当日涨跌幅、成交额与类型标签, 可直接作为回测的入场样本。

字段口径 (三个市场统一):
- window_ret: 1 分钟窗口涨幅, **比例** (0.025 = +2.5%);
- change_pct: 当日涨跌幅, **百分点** (5.12 = +5.12%)。注意 A 股 fast_rise.py 内部
  用比例 (0.0512), 写入时统一 ×100 归一为百分点, 与港股/美股对齐;
- amount: 当日累计成交额, 当地货币 (currency 列标明 CNY/HKD/USD);
- A 股独有的板块分级字段 (sector_name / tier / sector_rapid_count / sector_window_ret
  / sector_day_pct / sector_median / intraday_only) 对港股/美股为 NULL。

任何异常都不向上抛 (落库是增强能力, 不能拖垮监控/告警主链路); 连接失败后 10 分钟内
不再重试, 避免每次触发都白等一次连接超时。连接参数复用 hk_curve_store.mysql_config
(读项目根 .env 的 [mysql] 段)。
"""

from __future__ import annotations

import contextlib
import json
import logging
import threading
import time
from pathlib import Path
from typing import Any

from app.services.hk_curve_store import mysql_config

logger = logging.getLogger(__name__)

TABLE = "fast_rise_event"

# 连接失败后的退避: 主机不可达时 connect_timeout 会阻塞好几秒, 不能每次触发都试
_FAIL_BACKOFF = 600.0
_CONNECT_TIMEOUT = 4.0
_READ_TIMEOUT = 8.0
_WRITE_TIMEOUT = 8.0
_BATCH = 500

_MARKETS = ("cn", "hk", "us")

_lock = threading.Lock()
_state: dict[str, Any] = {"fail_until": 0.0}

_DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  market VARCHAR(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL COMMENT 'cn/hk/us',
  trade_date DATE NOT NULL COMMENT '交易所当地交易日',
  ts_ms BIGINT UNSIGNED NOT NULL COMMENT '触发时刻 Unix 毫秒时间戳 (UTC)',
  symbol VARCHAR(24) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
  name VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT '',
  price DECIMAL(18,6) NOT NULL DEFAULT 0 COMMENT '触发时现价 (当地货币)',
  window_ret DECIMAL(10,6) NOT NULL DEFAULT 0 COMMENT '1分钟窗口涨幅 比例, 0.025=+2.5%',
  change_pct DECIMAL(10,4) NOT NULL DEFAULT 0 COMMENT '当日涨跌幅 百分点, 5.12=+5.12%',
  amount DECIMAL(20,2) NOT NULL DEFAULT 0 COMMENT '当日累计成交额 (当地货币)',
  amount_rank SMALLINT UNSIGNED NULL COMMENT '触发时当日累计成交额全市场排名 (1=最大)',
  currency CHAR(3) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT '' COMMENT 'CNY/HKD/USD',
  day_kind VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT '' COMMENT '强势延续/超跌反弹',
  tags VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT '' COMMENT '标签, 逗号分隔',
  window_minutes TINYINT UNSIGNED NOT NULL DEFAULT 1,
  candidate_rank TINYINT UNSIGNED NULL COMMENT '同一轮推送内的排名 (1=最强)',
  sector_name VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL COMMENT 'A股: 同花顺概念',
  tier VARCHAR(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NULL COMMENT 'A股: 分级 强+/强/普通',
  sector_rapid_count SMALLINT UNSIGNED NULL COMMENT 'A股: 板块内 1 分钟速涨只数',
  sector_window_ret DECIMAL(10,6) NULL COMMENT 'A股: 板块窗口涨幅 比例',
  sector_day_pct DECIMAL(10,6) NULL COMMENT 'A股: 板块当日涨跌幅 比例',
  sector_median DECIMAL(10,6) NULL COMMENT 'A股: 板块广度 (中位涨幅 比例)',
  intraday_only TINYINT(1) NULL COMMENT 'A股: 是否仅日内标签',
  created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_fast_rise_event (market, trade_date, ts_ms, symbol),
  KEY idx_fast_rise_date (trade_date, market),
  KEY idx_fast_rise_symbol (market, symbol, trade_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci
"""

_COLS = (
    "market", "trade_date", "ts_ms", "symbol", "name", "price", "window_ret",
    "change_pct", "amount", "amount_rank", "currency", "day_kind", "tags", "window_minutes",
    "candidate_rank", "sector_name", "tier", "sector_rapid_count",
    "sector_window_ret", "sector_day_pct", "sector_median", "intraday_only",
)
# 旧表补列 (CREATE TABLE IF NOT EXISTS 不会给已存在的表加列)
_ALTER_AMOUNT_RANK = (
    f"ALTER TABLE {TABLE} ADD COLUMN amount_rank SMALLINT UNSIGNED NULL "
    "COMMENT '触发时当日累计成交额全市场排名 (1=最大)' AFTER amount"
)
_INSERT_SQL = (
    f"INSERT INTO {TABLE} ({', '.join(_COLS)}) "
    f"VALUES ({', '.join(['%s'] * len(_COLS))}) "
    "ON DUPLICATE KEY UPDATE "
    "name=VALUES(name), price=VALUES(price), window_ret=VALUES(window_ret), "
    "change_pct=VALUES(change_pct), amount=VALUES(amount), amount_rank=VALUES(amount_rank), currency=VALUES(currency), "
    "day_kind=VALUES(day_kind), tags=VALUES(tags), window_minutes=VALUES(window_minutes), "
    "candidate_rank=VALUES(candidate_rank), sector_name=VALUES(sector_name), "
    "tier=VALUES(tier), sector_rapid_count=VALUES(sector_rapid_count), "
    "sector_window_ret=VALUES(sector_window_ret), sector_day_pct=VALUES(sector_day_pct), "
    "sector_median=VALUES(sector_median), intraday_only=VALUES(intraday_only)"
)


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
        logger.debug("fast_rise_store: pymysql 不可用 (%s)", exc)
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
    except Exception as exc:  # noqa: BLE001 - 数据库不可用不能影响监控
        with _lock:
            _state["fail_until"] = time.time() + _FAIL_BACKOFF
        logger.warning("fast_rise_store: 连接 MySQL 失败, %.0fs 内不再重试: %s", _FAIL_BACKOFF, exc)
        return None, str(exc)
    try:
        with conn.cursor() as cur:
            cur.execute(_DDL)
            cur.execute(f"SHOW COLUMNS FROM {TABLE} LIKE 'amount_rank'")
            if cur.fetchone() is None:
                cur.execute(_ALTER_AMOUNT_RANK)
    except Exception as exc:  # noqa: BLE001
        with contextlib.suppress(Exception):
            conn.close()
        with _lock:
            _state["fail_until"] = time.time() + _FAIL_BACKOFF
        logger.warning("fast_rise_store: 建表失败: %s", exc)
        return None, str(exc)
    return conn, None


def _num(val: Any, default: float = 0.0) -> float:
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _opt_num(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _build_rows(
    market: str,
    trade_date: str,
    events: list[dict],
    *,
    currency: str = "",
) -> list[tuple]:
    """把一轮速涨事件转成待写入的行元组 (纯逻辑, 便于单测)。"""
    if market not in _MARKETS or not trade_date:
        return []
    rows: list[tuple] = []
    round_seen: dict[int, int] = {}  # 同一轮 (同一秒) 内的序号, 用作候选排名
    for ev in events or []:
        if not isinstance(ev, dict):
            continue
        sym = str(ev.get("symbol") or "").strip()
        ts_ms = int(_num(ev.get("ts"), 0.0))
        if not sym or ts_ms <= 0:
            continue
        raw_pct = _num(ev.get("change_pct"), 0.0)
        # A 股事件里的 change_pct 是比例 (0.0512), 港股/美股是百分点 (5.12) → 统一为百分点
        pct = raw_pct * 100.0 if market == "cn" else raw_pct
        tags = ev.get("tags") or []
        if not isinstance(tags, (list, tuple)):
            tags = [str(tags)]
        tags_str = ",".join(str(t).strip() for t in tags if str(t).strip())[:64]
        rank_raw = ev.get("candidate_rank")
        if rank_raw is not None:
            rank = int(_num(rank_raw, 0.0))
        else:
            # 事件 ts = 轮次秒 * 1000 + 轮内序号, 同一秒即同一轮; 补写整日事件时
            # 不能按全局下标排名, 否则会变成 1..N 的假排名
            sec = ts_ms // 1000
            round_seen[sec] = round_seen.get(sec, 0) + 1
            rank = round_seen[sec]
        sector_rapid = ev.get("sector_rapid_count")
        intraday = ev.get("intraday_only")
        rows.append((
            market,
            trade_date,
            ts_ms,
            sym[:24],
            str(ev.get("name") or sym)[:64],
            round(_num(ev.get("price"), 0.0), 6),
            round(_num(ev.get("window_ret"), 0.0), 6),
            round(pct, 4),
            round(_num(ev.get("amount"), 0.0), 2),
            int(_num(ev.get("amount_rank"), 0.0)) or None,
            (currency or "")[:3],
            str(ev.get("day_kind") or "")[:16],
            tags_str,
            int(_num(ev.get("window_minutes"), 1.0)) or 1,
            rank if 0 < rank <= 255 else None,
            str(ev["sector_name"])[:64] if ev.get("sector_name") else None,
            str(ev["tier"])[:8] if ev.get("tier") else None,
            int(_num(sector_rapid, 0.0)) if sector_rapid is not None else None,
            _opt_num(ev.get("sector_window_ret")),
            _opt_num(ev.get("sector_day_pct")),
            _opt_num(ev.get("sector_median")),
            (1 if intraday else 0) if intraday is not None else None,
        ))
    return rows


def save_events(
    market: str,
    trade_date: str,
    events: list[dict],
    *,
    currency: str = "",
) -> bool:
    """幂等写入若干条速涨事件 (同键覆盖)。返回是否写成功; 任何异常都不向上抛。"""
    try:
        rows = _build_rows(market, trade_date, events, currency=currency)
    except Exception as exc:  # noqa: BLE001
        logger.warning("fast_rise_store: 事件归一失败: %s", exc)
        return False
    if not rows:
        return True
    try:
        conn, _ = _connect()
    except Exception as exc:  # noqa: BLE001
        logger.warning("fast_rise_store: 连接异常: %s", exc)
        return False
    if conn is None:
        return False
    try:
        with conn.cursor() as cur:
            for i in range(0, len(rows), _BATCH):
                cur.executemany(_INSERT_SQL, rows[i : i + _BATCH])
    except Exception as exc:  # noqa: BLE001
        with _lock:
            _state["fail_until"] = time.time() + _FAIL_BACKOFF
        logger.warning("fast_rise_store: 写入失败: %s", exc)
        return False
    finally:
        with contextlib.suppress(Exception):
            conn.close()
    return True


def backfill_state_file(market: str, state_path, currency: str = "") -> int:
    """把当日 JSON 状态里已触发但尚未入库的事件补写进库 (幂等)。返回补写条数。"""
    try:
        raw = json.loads(Path(state_path).read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return 0
    if not isinstance(raw, dict):
        return 0
    day = str(raw.get("date") or "").strip()
    events = raw.get("events")
    if not day or not isinstance(events, list) or not events:
        return 0
    ok = save_events(market, day, events, currency=currency)
    if not ok:
        return 0
    return len(_build_rows(market, day, events, currency=currency))
