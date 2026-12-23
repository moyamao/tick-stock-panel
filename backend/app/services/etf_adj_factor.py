"""ETF 复权因子 — 东财基金档案「分红送配」事件表。

数据源
------
``https://fundf10.eastmoney.com/fhsp_{code}.html`` 的现金分红表与拆分折算表。
不需要 Key，页面为服务端渲染的普通 HTML 表格。

口径
----
事件级 ``ex_factor``（与个股 ``adj_factor`` 契约一致，**非累积**）：

* 现金分红：``prev_close / (prev_close - 每份分红)``
* 拆分/折算：比例 ``N``（页面 ``1:N``；份额折算 ``1:0.6945`` 表示 1 份变
  0.6945 份，价格上升，因此 N<1 时早期价格会被向上调整）
* 同日分红 + 拆分：两项相乘

除权日（价格调整生效日）与页面日期存在一天偏差（已用腾讯前复权 K 线对拍
512480 / 513100 / 510880 / 511880）：

* 分红：``除息日``（= 权益登记日的下一个交易日）；若页面 ``除息日`` 与
  ``权益登记日`` 相同（如货币 ETF），实际跳空在权益登记日的下一个交易日。
* 拆分/折算：``拆分折算日`` 的**下一个交易日**（份额盘后生效，次日开盘价调整）。

``prev_close`` 取本地 ``kline_etf_daily`` 的原始收盘（不复权）；早于本地历史
起点的事件直接跳过（在 ``cum/total`` 比值中抵消，对已存价格零影响）。

缓存
----
解析后的原始事件缓存在 ``data/cache/em_etf_events.parquet``，
刷新时间戳在 ``data/cache/em_etf_events_meta.parquet``。
默认 72 小时刷新一次（``EM_ETF_EVENTS_TTL_HOURS`` 可覆盖）；新标的首轮必抓，
抓取失败的标的不更新 ``fetched_at``，下一轮自动重试。
"""
from __future__ import annotations

import bisect
import html
import logging
import math
import os
import re
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

from app.market_time import cn_today
from app.parquet import parquet_glob, scan_daily_partitioned
from app.services.fs_utils import atomic_write_parquet

logger = logging.getLogger(__name__)

FHSP_URL = "https://fundf10.eastmoney.com/fhsp_{code}.html"
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
    ),
    "Referer": "https://fundf10.eastmoney.com/",
}

DEFAULT_TTL_HOURS = 72.0
_WORKERS = 4
_RATE = 4.0  # 请求/秒; 东财对 fundf10 有频率封控 (HTTP 514)
_RETRY_DELAYS = (1.5, 4.0, 8.0)
_PROGRESS_STEP = 50

# 本地 ex-date 当天涨跌幅超过该阈值说明事件日期/因子明显错位, 剔除并告警。
_MAX_ABS_EX_RETURN = 0.35

EVENT_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "kind": pl.String,          # dividend / split
    "record_date": pl.Date,     # 权益登记日 (split 为 null)
    "event_date": pl.Date,      # 除息日 / 拆分折算日 (页面日期)
    "value": pl.Float64,        # 每份分红(元) / 拆分折算比例(1:N 的 N)
}
_META_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "fetched_ts": pl.Float64,   # epoch seconds (UTC)
}
FACTOR_SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.String,
    "trade_date": pl.Date,
    "ex_factor": pl.Float64,
    "dividend": pl.Float64,
    "prev_close": pl.Float64,
}

_TABLE_RE = re.compile(r"<table[^>]*>([\s\S]*?)</table>", re.I)
_ROW_RE = re.compile(r"<tr[^>]*>([\s\S]*?)</tr>", re.I)
_CELL_RE = re.compile(r"<t[dh][^>]*>([\s\S]*?)</t[dh]>", re.I)
_TAG_RE = re.compile(r"<[^>]+>")
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_AMOUNT_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*元")
_RATIO_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*[:：]\s*([0-9]+(?:\.[0-9]+)?)")

_CACHE_LOCK = threading.Lock()


def _empty_factors() -> pl.DataFrame:
    return pl.DataFrame(schema=FACTOR_SCHEMA)


def _empty_events() -> pl.DataFrame:
    return pl.DataFrame(schema=EVENT_SCHEMA)


def _empty_meta() -> pl.DataFrame:
    return pl.DataFrame(schema=_META_SCHEMA)


def _cells(row_html: str) -> list[str]:
    return [
        re.sub(r"\s+", " ", html.unescape(_TAG_RE.sub(" ", cell))).strip()
        for cell in _CELL_RE.findall(row_html)
    ]


def _parse_date(text: str) -> date | None:
    m = _DATE_RE.search(text or "")
    if not m:
        return None
    try:
        return date.fromisoformat(m.group(0))
    except ValueError:
        return None


def parse_fhsp_html(html_text: str) -> list[dict]:
    """解析东财分红送配页 HTML，返回原始事件行（不含 symbol）。"""
    out: list[dict] = []
    for table in _TABLE_RE.findall(html_text or ""):
        rows = _ROW_RE.findall(table)
        if not rows:
            continue
        header_text = " ".join(_cells(rows[0]))
        if "权益登记日" in header_text or "除息日" in header_text:
            for row in rows[1:]:
                c = _cells(row)
                if len(c) < 4:
                    continue
                rec = _parse_date(c[1])
                exd = _parse_date(c[2])
                if rec is None and exd is None:
                    continue
                text = c[3]
                m = _AMOUNT_RE.search(text)
                if not m:
                    continue
                amount = float(m.group(1))
                if "每10份" in text:
                    amount /= 10.0
                elif "每份" not in text:
                    # 单位不明确, 宁可跳过也不猜
                    logger.debug("东财分红单位无法识别: %s", text)
                    continue
                if amount <= 0:
                    continue
                out.append({
                    "kind": "dividend",
                    "record_date": rec or exd,
                    "event_date": exd or rec,
                    "value": amount,
                })
        elif "拆分折算日" in header_text or "拆分折算比例" in header_text:
            for row in rows[1:]:
                c = _cells(row)
                if len(c) < 4:
                    continue
                day = _parse_date(c[1])
                if day is None:
                    continue
                m = _RATIO_RE.search(c[3])
                if not m:
                    continue
                left, right = float(m.group(1)), float(m.group(2))
                if left <= 0 or right <= 0:
                    continue
                out.append({
                    "kind": "split",
                    "record_date": None,
                    "event_date": day,
                    "value": right / left,
                })
    return out


def _load_events(path: Path) -> pl.DataFrame:
    if not path.exists():
        return _empty_events()
    try:
        df = pl.read_parquet(path)
    except Exception as exc:  # noqa: BLE001 — 缓存损坏不能阻断同步
        logger.warning("东财 ETF 复权事件缓存损坏, 重新抓取: %s (%s)", path, exc)
        return _empty_events()
    if not all(col in df.columns for col in EVENT_SCHEMA):
        return _empty_events()
    return df.select([
        pl.col(name).cast(dtype, strict=False).alias(name)
        for name, dtype in EVENT_SCHEMA.items()
    ])


def _load_meta(path: Path) -> pl.DataFrame:
    if not path.exists():
        return _empty_meta()
    try:
        df = pl.read_parquet(path)
    except Exception:  # noqa: BLE001
        return _empty_meta()
    if not all(col in df.columns for col in _META_SCHEMA):
        return _empty_meta()
    return df.select([
        pl.col(name).cast(dtype, strict=False).alias(name)
        for name, dtype in _META_SCHEMA.items()
    ])


class _Throttle:
    """跨工作线程共享的令牌桶。"""

    def __init__(self, rate: float) -> None:
        self._gap = 1.0 / max(rate, 0.1)
        self._lock = threading.Lock()
        self._next = 0.0

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            delay = max(0.0, self._next - now)
            self._next = max(now, self._next) + self._gap
        if delay > 0:
            time.sleep(delay)


def _http_fetch(symbol: str) -> str:
    code = (symbol or "").split(".")[0].strip()
    if not code.isdigit():
        raise ValueError(f"非法 ETF 代码: {symbol!r}")
    url = FHSP_URL.format(code=code)
    req = urllib.request.Request(url, headers=_HEADERS)
    with urllib.request.urlopen(req, timeout=20) as resp:
        return resp.read().decode("utf-8", "ignore")


def _ttl_hours(override: float | None = None) -> float:
    if override is not None:
        return max(0.0, float(override))
    raw = os.environ.get("EM_ETF_EVENTS_TTL_HOURS", "").strip()
    if not raw:
        return DEFAULT_TTL_HOURS
    try:
        return max(0.0, float(raw))
    except ValueError:
        return DEFAULT_TTL_HOURS


def _cache_paths(data_dir: Path) -> tuple[Path, Path]:
    cache_dir = Path(data_dir) / "cache"
    return cache_dir / "em_etf_events.parquet", cache_dir / "em_etf_events_meta.parquet"


def refresh_events(
    symbols: list[str],
    data_dir: Path,
    *,
    fetcher=None,
    force: bool = False,
    ttl_hours: float | None = None,
    on_chunk_done=None,
) -> pl.DataFrame:
    """确保 symbols 的原始事件已缓存并返回缓存事件表（可能包含更早历史）。"""
    wanted = sorted({s for s in symbols if s})
    if not wanted:
        return _empty_events()
    events_path, meta_path = _cache_paths(data_dir)
    fetch = fetcher or _http_fetch
    ttl = timedelta(hours=_ttl_hours(ttl_hours))

    with _CACHE_LOCK:
        events_df = _load_events(events_path)
        meta_df = _load_meta(meta_path)
        fetched_map = {
            row["symbol"]: row["fetched_ts"]
            for row in meta_df.iter_rows(named=True)
        }
        now_ts = datetime.now().timestamp()
        stale: list[str] = []
        for sym in wanted:
            ts = fetched_map.get(sym)
            if force or ts is None:
                stale.append(sym)
            elif now_ts - float(ts) >= ttl.total_seconds():
                stale.append(sym)

        if stale:
            throttle = _Throttle(_RATE)
            delays = _RETRY_DELAYS

            def _one(sym: str):
                last_exc: Exception | None = None
                for attempt in range(len(delays) + 1):
                    throttle.wait()
                    try:
                        html_text = fetch(sym)
                        return sym, parse_fhsp_html(html_text), None
                    except Exception as exc:  # noqa: BLE001 — 单只失败不影响其余
                        last_exc = exc
                        if attempt < len(delays):
                            time.sleep(delays[attempt])
                return sym, None, last_exc

            results: list[tuple[str, list[dict] | None, Exception | None]] = []
            total = len(stale)
            done = 0
            with ThreadPoolExecutor(max_workers=max(1, min(_WORKERS, total))) as pool:
                futures = [pool.submit(_one, sym) for sym in stale]
                for fut in as_completed(futures):
                    results.append(fut.result())
                    done += 1
                    if on_chunk_done and (done == total or done % _PROGRESS_STEP == 0):
                        on_chunk_done(done, total)

            succeeded = {sym for sym, evs, err in results if err is None and evs is not None}
            failed = [(sym, err) for sym, evs, err in results if err is not None or evs is None]
            if failed:
                sample = ", ".join(f"{sym}({type(err).__name__})" for sym, err in failed[:5])
                logger.warning(
                    "东财 ETF 复权事件抓取失败 %d/%d 只, 保留旧缓存稍后重试 (样例: %s)",
                    len(failed), total, sample,
                )

            if succeeded:
                new_rows: list[dict] = []
                for sym, evs, _err in results:
                    if sym not in succeeded or not evs:
                        continue
                    for ev in evs:
                        new_rows.append({"symbol": sym, **ev})
                kept_events = (
                    events_df.filter(~pl.col("symbol").is_in(sorted(succeeded)))
                    if not events_df.is_empty() else events_df
                )
                if new_rows:
                    fresh = pl.DataFrame(new_rows, schema=EVENT_SCHEMA)
                    events_df = (
                        pl.concat([kept_events, fresh], how="vertical")
                        if not kept_events.is_empty() else fresh
                    )
                else:
                    events_df = kept_events
                events_df = (
                    events_df.unique(
                        subset=["symbol", "kind", "record_date", "event_date", "value"],
                        keep="last",
                    ).sort(["symbol", "event_date", "kind"])
                    if not events_df.is_empty() else _empty_events()
                )
                new_meta = pl.DataFrame(
                    {"symbol": sorted(succeeded), "fetched_ts": [now_ts] * len(succeeded)},
                    schema=_META_SCHEMA,
                )
                kept_meta = (
                    meta_df.filter(~pl.col("symbol").is_in(sorted(succeeded)))
                    if not meta_df.is_empty() else meta_df
                )
                meta_df = (
                    pl.concat([kept_meta, new_meta], how="vertical")
                    if not kept_meta.is_empty() else new_meta
                ).sort("symbol")
                events_path.parent.mkdir(parents=True, exist_ok=True)
                atomic_write_parquet(events_df, events_path)
                atomic_write_parquet(meta_df, meta_path)
                logger.info(
                    "东财 ETF 复权事件: 刷新 %d 只 (成功 %d, 失败 %d), 缓存事件 %d 条",
                    total, len(succeeded), len(failed), events_df.height,
                )
        elif not events_df.is_empty():
            logger.debug("东财 ETF 复权事件: 全部命中缓存 (%d 只)", len(wanted))

        if events_df.is_empty():
            return _empty_events()
        return events_df.filter(pl.col("symbol").is_in(wanted))


def _load_etf_daily(data_dir: Path, symbols: list[str]) -> pl.DataFrame:
    daily_dir = Path(data_dir) / "kline_etf_daily"
    if not daily_dir.exists():
        return pl.DataFrame()
    files = parquet_glob(daily_dir)
    if not files:
        return pl.DataFrame()
    try:
        df = (
            scan_daily_partitioned(files)
            .filter(pl.col("symbol").is_in(symbols))
            .select(["symbol", "date", "close"])
            .collect()
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("读取本地 ETF 日K失败: %s", exc)
        return pl.DataFrame()
    if df.is_empty():
        return df
    return (
        df.with_columns(
            pl.col("date").cast(pl.Date, strict=False),
            pl.col("close").cast(pl.Float64, strict=False),
        )
        .drop_nulls(["symbol", "date", "close"])
        .unique(subset=["symbol", "date"], keep="last")
        .sort(["symbol", "date"])
    )


def has_local_etf_daily(data_dir: Path) -> bool:
    daily_dir = Path(data_dir) / "kline_etf_daily"
    return daily_dir.exists() and any(daily_dir.glob("date=*"))


def _next_weekday(day: date) -> date:
    nxt = day + timedelta(days=1)
    while nxt.weekday() >= 5:
        nxt += timedelta(days=1)
    return nxt


def derive_adj_factors(
    symbols: list[str],
    events: pl.DataFrame,
    daily: pl.DataFrame,
    start_date: date | None,
    end_date: date | None,
) -> pl.DataFrame:
    """把原始事件表换算成事件级 ex_factor（依赖本地原始日K提供 prev_close）。"""
    if events.is_empty() or daily.is_empty() or not symbols:
        return _empty_factors()
    wanted = set(symbols)
    events = events.filter(pl.col("symbol").is_in(sorted(wanted)))
    if events.is_empty():
        return _empty_factors()
    daily = daily.filter(pl.col("symbol").is_in(sorted(wanted)))
    if daily.is_empty():
        return _empty_factors()

    calendar = sorted(set(daily["date"].to_list()))
    if not calendar:
        return _empty_factors()
    cal_first = calendar[0]

    by_symbol: dict[str, tuple[list[date], list[float]]] = {}
    for sym, sub in daily.group_by("symbol", maintain_order=True):
        key = sym[0] if isinstance(sym, tuple) else sym
        by_symbol[key] = (sub["date"].to_list(), sub["close"].to_list())

    def _next_cal_day(day: date) -> date | None:
        idx = bisect.bisect_right(calendar, day)
        return calendar[idx] if idx < len(calendar) else None

    # 先按 (symbol, ex_date) 聚合事件, 后续统一算因子
    grouped: dict[tuple[str, date], dict] = {}
    for row in events.iter_rows(named=True):
        sym = row["symbol"]
        if sym not in by_symbol:
            continue
        kind = row["kind"]
        value = float(row["value"]) if row["value"] is not None else 0.0
        if value <= 0:
            continue
        kind_date = row["event_date"] or row["record_date"]
        if kind_date is None:
            continue
        if kind == "dividend":
            rec = row["record_date"]
            if rec is not None and row["event_date"] is not None and row["event_date"] > rec:
                ex = row["event_date"]
            else:
                base = rec or row["event_date"]
                ex = _next_cal_day(base) or _next_weekday(base)
        elif kind == "split":
            ex = _next_cal_day(kind_date) or _next_weekday(kind_date)
        else:
            continue
        if ex < cal_first:
            # 早于本地历史起点的除权只影响本地不存在的价格
            continue
        if start_date is not None and ex < start_date:
            continue
        if end_date is not None and ex > end_date:
            continue
        dates, closes = by_symbol[sym]
        idx = bisect.bisect_left(dates, ex) - 1
        if idx < 0:
            continue
        prev_close = closes[idx]
        if prev_close <= 0:
            continue
        acc = grouped.setdefault((sym, ex), {"prev_close": prev_close, "dividend": 0.0, "split": 1.0})
        if kind == "dividend":
            acc["dividend"] += value
        else:
            acc["split"] *= value

    rows: list[dict] = []
    for (sym, ex), acc in sorted(grouped.items()):
        prev_close = acc["prev_close"]
        factor = 1.0
        dividend = acc["dividend"]
        if dividend > 0:
            if prev_close <= dividend:
                logger.warning(
                    "东财 ETF 复权因子跳过 %s %s: 每份分红 %.4f >= 前收 %.4f",
                    sym, ex, dividend, prev_close,
                )
                continue
            factor *= prev_close / (prev_close - dividend)
        factor *= acc["split"]
        if not math.isfinite(factor) or factor <= 0:
            continue
        dates, closes = by_symbol[sym]
        idx = bisect.bisect_left(dates, ex)
        if idx < len(dates) and dates[idx] == ex:
            ex_close = closes[idx]
            ret = ex_close * factor / prev_close - 1.0
            if abs(ret) > _MAX_ABS_EX_RETURN:
                logger.warning(
                    "东财 ETF 复权因子自检剔除 %s %s: 除权日复权后涨跌幅 %.1f%% 异常 (因子 %.4f)",
                    sym, ex, ret * 100, factor,
                )
                continue
        rows.append({
            "symbol": sym,
            "trade_date": ex,
            "ex_factor": factor,
            "dividend": dividend if dividend > 0 else None,
            "prev_close": prev_close,
        })
    if not rows:
        return _empty_factors()
    return pl.DataFrame(rows, schema=FACTOR_SCHEMA).sort(["symbol", "trade_date"])


def sync_etf_adj_factors(
    data_dir: Path,
    symbols: list[str],
    start_time: datetime | None,
    end_time: datetime | None,
    *,
    on_chunk_done=None,
    fetcher=None,
    force: bool = False,
    ttl_hours: float | None = None,
) -> pl.DataFrame:
    """ETF 东财事件源入口：刷新事件缓存 + 用本地原始日K推导窗口内因子。"""
    data_dir = Path(data_dir)
    if not symbols:
        return _empty_factors()
    wanted = sorted({s for s in symbols if s})
    daily = _load_etf_daily(data_dir, wanted)
    if daily.is_empty():
        return _empty_factors()
    known = set(daily["symbol"].unique().to_list())
    wanted = [s for s in wanted if s in known]
    if not wanted:
        return _empty_factors()
    events = refresh_events(
        wanted, data_dir,
        fetcher=fetcher, force=force, ttl_hours=ttl_hours,
        on_chunk_done=on_chunk_done,
    )
    if events.is_empty():
        return _empty_factors()
    start_date = start_time.date() if start_time is not None else None
    end_date = end_time.date() if end_time is not None else cn_today()
    return derive_adj_factors(wanted, events, daily, start_date, end_date)
