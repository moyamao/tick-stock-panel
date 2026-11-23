"""QDC 全周期 K 线 (2011-01 起全市场日线/分钟线 + 复权因子) 的只读接入层。

选型: **原地挂载, 零拷贝**。
    上游 56GB / 45.5 亿行, 若按 TSP 的 date= 分区重写一份需 ~50GB 额外磁盘
    与数小时重写, 收益仅是数据结构统一。实测上游年文件内部按 symbol 排序,
    DuckDB row-group 统计剪枝足够准 (M4 / 6 线程实测):
        单只标的 1 分钟一年      0.20s
        单只标的 1 分钟 15 年    0.40s (跨 25 个文件)
        单日全市场 1 分钟        0.60s
    因此用 qdc_* 只读视图 + qdc_hist 插件访问, 不参与 data/ 下的写入链路
    (kline_sync / enriched / 盘后管道都看不到它, 行为完全不变)。

剪枝要点: 过滤必须落在**上游原始列** (symbol / ts) 上才能命中 parquet 统计。
    symbol 经映射 (600000.XSHG → 600000.SH) 后是表达式, 拿去过滤会退化成全表扫。
    故: query_* 入口把条件拼进扫描层; 视图额外保留 src_symbol 供手写 SQL 用。

口径映射 (上游 → TSP):
    symbol      600000.XSHG → 600000.SH; .XSHE → .SZ; .XBSE → .BJ
    date        ts 为 Unix 毫秒; 日线 ts 是当日 UTC 零点(北京 08:00) → 取日期
    datetime    1 分钟: 已是 bar 结束时刻 (09:31~15:00), 另有独立的 09:30
                集合竞价根, 故 241 根/日 → 视图与 TSP kline_minute 均是 241 根
                (2026-11-20 起不再把竞价根并入 09:31)
                5/15/30/60 分钟: 上游是 bar 开始时刻 (09:30/09:35/...), 视图统一
                +period 转成 TSP 的 bar 结束口径 (09:35/09:40/...)
    volume      上游「股」→ TSP「手」(÷100); 日线取整 BIGINT, 分钟保留小数
    amount      元, 直接透传
    时区        epoch_ms(ts) + 8h = 北京墙钟 naive, 不依赖会话 TimeZone
"""
from __future__ import annotations

import logging
import re
import threading
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path

import polars as pl

from app.config import settings

logger = logging.getLogger(__name__)

# 上游周期目录名 ↔ TSP freq
FREQ_DIRS: dict[str, str] = {
    "1m": "1分钟",
    "5m": "5分钟",
    "15m": "15分钟",
    "30m": "30分钟",
    "60m": "60分钟",
}
# bar 开始时刻 → 结束时刻的偏移 (1 分钟上游已是结束时刻, 偏移 0)
FREQ_MINUTES: dict[str, int] = {"1m": 0, "5m": 5, "15m": 15, "30m": 30, "60m": 60}

_PROJECT_ROOT = Path(__file__).resolve().parents[2]

# 上游 symbol 后缀 → TSP 交易所后缀
_SYM_CASE_SQL = """CASE
        WHEN symbol LIKE '%.XSHG' THEN replace(symbol, '.XSHG', '.SH')
        WHEN symbol LIKE '%.XSHE' THEN replace(symbol, '.XSHE', '.SZ')
        WHEN symbol LIKE '%.XBSE' THEN replace(symbol, '.XBSE', '.BJ')
        ELSE symbol END"""
_EXCHANGE_SQL = """CASE split_part(symbol, '.', 2)
        WHEN 'SH' THEN 'SH' WHEN 'SZ' THEN 'SZ' WHEN 'BJ' THEN 'BJ' ELSE NULL END"""

_BJ = timezone(timedelta(hours=8))
_conn_lock = threading.Lock()
# 上游代码白名单 (600000.XSHG / 920873.XBSE), 用于内联字面量前校验
_SYMBOL_RE = re.compile(r"[0-9A-Z]{2,8}\.(?:XSHG|XSHE|XBSE)")


def normalize_freq(freq: str | None) -> str:
    """把 '1m' / '1min' / '5m' / '5' 统一成 FREQ_DIRS 的键。"""
    raw = (freq or "1m").strip().lower()
    if raw.endswith("min"):
        raw = raw[:-3] + "m"
    elif raw.isdigit():
        raw = raw + "m"
    if raw not in FREQ_DIRS:
        raise ValueError(f"QDC 历史库不支持的周期: {freq!r} (支持 {sorted(FREQ_DIRS)})")
    return raw


def root() -> Path | None:
    """外部历史库根目录; 未配置或目录不存在返回 None。"""
    raw = str(getattr(settings, "qdc_data_root", "") or "").strip()
    if not raw:
        return None
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = (_PROJECT_ROOT / path).resolve()
    if not (path / "日线").is_dir():
        logger.debug("qdc_data_root 已配置但缺少「日线」子目录: %s", path)
        return None
    return path


def available() -> bool:
    return root() is not None


def _glob(*parts: str) -> str:
    base = root()
    if base is None:
        raise RuntimeError("未接入 QDC 历史库 (配置 qdc_data_root 后可用)")
    return base.joinpath(*parts).as_posix()


# ---------------------------------------------------------------- SQL 构造


def _daily_sql(where: str = "") -> str:
    """日线 SELECT; where 里的条件直接落在上游列 (symbol / ts) 上以命中剪枝。"""
    glob = _glob("日线", "*.parquet")
    return f"""
        SELECT {_SYM_CASE_SQL} AS symbol,
               CAST(epoch_ms(ts) + INTERVAL 8 HOUR AS DATE) AS date,
               CAST(open AS DOUBLE)  AS open,
               CAST(high AS DOUBLE)  AS high,
               CAST(low AS DOUBLE)   AS low,
               CAST(close AS DOUBLE) AS close,
               CAST(round(volume / 100.0) AS BIGINT) AS volume,
               CAST(amount AS DOUBLE) AS amount,
               ts AS quote_ts,
               symbol AS src_symbol
        FROM read_parquet('{glob}', union_by_name=true)
        {where}
    """


def _minute_sql(freq: str, where: str = "") -> str:
    """分钟 SELECT; datetime 统一为 bar 结束时刻的北京墙钟。"""
    key = normalize_freq(freq)
    glob = _glob(FREQ_DIRS[key], "*.parquet")
    offset = FREQ_MINUTES[key]
    shift = f" + INTERVAL {offset} MINUTE" if offset else ""
    return f"""
        SELECT {_SYM_CASE_SQL} AS symbol,
               CAST(epoch_ms(ts) + INTERVAL 8 HOUR{shift} AS TIMESTAMP) AS datetime,
               CAST(open AS DOUBLE)  AS open,
               CAST(high AS DOUBLE)  AS high,
               CAST(low AS DOUBLE)   AS low,
               CAST(close AS DOUBLE) AS close,
               CAST(volume / 100.0 AS DOUBLE) AS volume,
               CAST(amount AS DOUBLE) AS amount,
               symbol AS src_symbol
        FROM read_parquet('{glob}', union_by_name=true)
        {where}
    """


def daily_select() -> str:
    return _daily_sql()


def minute_select(freq: str) -> str:
    return _minute_sql(freq)


def adj_select(where: str = "") -> str:
    glob = _glob("复权因子", "all.parquet")
    return f"""
        SELECT {_SYM_CASE_SQL} AS symbol,
               CAST(d AS DATE) AS trade_date,
               CAST(hfq_factor AS DOUBLE) AS ex_factor,
               symbol AS src_symbol
        FROM read_parquet('{glob}')
        {where}
    """


def instruments_select() -> str:
    """由日线反推标的清单 (含已退市, 回测无幸存者偏差)。"""
    return f"""
        SELECT symbol,
               split_part(symbol, '.', 1) AS code,
               {_EXCHANGE_SQL} AS exchange,
               'stock' AS asset_type,
               'qdc' AS source,
               min(date) AS first_date,
               max(date) AS last_date,
               count(*)  AS bars
        FROM ({_daily_sql()})
        GROUP BY ALL
    """


def view_statements() -> dict[str, str]:
    """qdc_* 只读视图; 未接入历史库时返回空字典。"""
    if not available():
        return {}
    views: dict[str, str] = {
        "qdc_daily": _daily_sql(),
        "qdc_adj_factor": adj_select(),
        "qdc_instruments": instruments_select(),
    }
    for key in FREQ_DIRS:
        views[f"qdc_minute_{key}"] = _minute_sql(key)
    return {name: f"CREATE OR REPLACE VIEW {name} AS {sql}" for name, sql in views.items()}


def register_views(db, *, log_prefix: str = "qdc view") -> list[str]:
    """在给定 DuckDB 连接上挂只读视图, 返回成功挂载的视图名。"""
    registered: list[str] = []
    for name, sql in view_statements().items():
        try:
            db.execute(sql)
            registered.append(name)
        except Exception as exc:  # noqa: BLE001
            logger.debug("%s %s skipped: %s", log_prefix, name, exc)
    if registered:
        logger.info("QDC 历史库已挂载只读视图: %s", ", ".join(registered))
    return registered


# ---------------------------------------------------------------- 代码互转


def to_tsp_symbol(symbol: str) -> str:
    s = (symbol or "").strip().upper()
    for src, dst in ((".XSHG", ".SH"), (".XSHE", ".SZ"), (".XBSE", ".BJ")):
        if s.endswith(src):
            return s[: -len(src)] + dst
    return s


def to_qdc_symbol(symbol: str) -> str:
    s = (symbol or "").strip().upper()
    for src, dst in ((".SH", ".XSHG"), (".SZ", ".XSHE"), (".BJ", ".XBSE")):
        if s.endswith(src):
            return s[: -len(src)] + dst
    return s


# ---------------------------------------------------------------- 查询入口


def connect():
    """查询用的独立 DuckDB 连接 (不与 DataStore 的连接争锁)。"""
    import duckdb

    con = duckdb.connect(database=":memory:")
    con.execute("SET threads=4")
    return con


def _symbol_cond(symbols: list[str]) -> tuple[list[str], list[str]]:
    """TSP 代码 → 上游 symbol 的 IN 条件 (落在原始列上, 可命中剪枝)。

    直接内联字面量而不是占位符: 全市场单次要绑 5000+ 个参数, 预编译绑定开销
    比查询本身还大; 代码已按 `数字/字母 + 交易所后缀` 白名单校验, 无注入面。
    """
    raws = [to_qdc_symbol(s) for s in symbols if s]
    safe = [s for s in raws if _SYMBOL_RE.fullmatch(s)]
    if not safe:
        return ["1 = 0"], []
    return [f"symbol IN ({', '.join(repr(s) for s in safe)})"], []


def _daily_ts_bounds(start: str | date | None, end: str | date | None) -> tuple[int | None, int | None]:
    """日线 ts 是当日 UTC 零点; 用 UTC 毫秒边界过滤原始 ts 列。"""
    def to_ms(v, *, next_day: bool) -> int:
        d = v if isinstance(v, date) else datetime.fromisoformat(str(v)[:10]).date()
        if next_day:
            d = d + timedelta(days=1)
        return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp() * 1000)

    return (
        to_ms(start, next_day=False) if start else None,
        to_ms(end, next_day=True) - 1 if end else None,
    )


def _minute_ts_bounds(start, end) -> tuple[int | None, int | None]:
    """北京时间墙钟 → epoch 毫秒; 只给日期时, 起点取 00:00、终点取当日 23:59:59。"""
    def to_ms(v, *, end_of_day: bool) -> int:
        text = str(v)
        if isinstance(v, datetime):
            dt = v
        elif isinstance(v, date):
            dt = datetime(v.year, v.month, v.day)
        elif len(text) <= 10:
            dt = datetime.fromisoformat(text[:10])
        else:
            dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_BJ)
        # 结束边界给了零点 (调用方按「某天」传 datetime) 时, 视为当日收盘
        if end_of_day and dt.time() == dtime(0, 0):
            dt = dt + timedelta(hours=23, minutes=59, seconds=59)
        return int(dt.timestamp() * 1000)

    return (
        to_ms(start, end_of_day=False) if start else None,
        to_ms(end, end_of_day=True) if end else None,
    )


def query_daily(
    symbols: list[str] | None = None,
    start_date: str | date | None = None,
    end_date: str | date | None = None,
) -> pl.DataFrame:
    """按需取日线 (TSP 口径: symbol .SH/.SZ/.BJ, volume 手, date Date)。"""
    conds, params = _symbol_cond(list(symbols or []))
    lo, hi = _daily_ts_bounds(start_date, end_date)
    if lo is not None:
        conds.append("ts >= ?")
        params.append(lo)
    if hi is not None:
        conds.append("ts <= ?")
        params.append(hi)
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    sql = _daily_sql(where) + " ORDER BY symbol, date"
    with _conn_lock, connect() as con:
        return con.execute(sql, params).pl()


def query_minute(
    symbols: list[str] | None = None,
    freq: str = "1m",
    start_dt: str | datetime | None = None,
    end_dt: str | datetime | None = None,
) -> pl.DataFrame:
    """按需取分钟线 (datetime 为 bar 结束的北京墙钟; 1 分钟含 09:30 竞价根)。"""
    conds, params = _symbol_cond(list(symbols or []))
    lo, hi = _minute_ts_bounds(start_dt, end_dt)
    if lo is not None:
        conds.append("ts >= ?")
        params.append(lo)
    if hi is not None:
        conds.append("ts <= ?")
        params.append(hi)
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    sql = _minute_sql(freq, where) + " ORDER BY symbol, datetime"
    with _conn_lock, connect() as con:
        return con.execute(sql, params).pl()


def query_adj(symbols: list[str] | None = None) -> pl.DataFrame:
    conds, params = _symbol_cond(list(symbols or []))
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    sql = adj_select(where) + " ORDER BY symbol, trade_date"
    with _conn_lock, connect() as con:
        return con.execute(sql, params).pl()


def inventory() -> dict:
    """各周期文件数/体积 + 日线规模, 供盘点脚本使用。"""
    base = root()
    if base is None:
        return {"available": False}
    with _conn_lock, connect() as con:
        daily = con.execute(
            f"""SELECT count(*) AS rows, count(DISTINCT symbol) AS symbols,
                       min(date) AS start, max(date) AS end
                FROM ({_daily_sql()})"""
        ).pl().row(0, named=True)
        adj = con.execute(
            f"SELECT count(*) AS rows, count(DISTINCT symbol) AS symbols FROM ({adj_select()})"
        ).pl().row(0, named=True)
    freqs = {}
    for key, dirname in FREQ_DIRS.items():
        files = sorted((base / dirname).glob("*.parquet"))
        freqs[key] = {"files": len(files), "bytes": sum(f.stat().st_size for f in files)}
    return {"available": True, "root": base.as_posix(), "daily": dict(daily), "minute": freqs, "adj": dict(adj)}
