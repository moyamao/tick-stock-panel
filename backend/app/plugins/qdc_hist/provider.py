"""QDC 本地全周期历史库插件 (daily / adj_factor / minute)。

数据源: settings.qdc_data_root 指向的 QDC 导出目录 (2011-01 起, 含退市)。
读取层实现在 app/qdc_store.py (零拷贝原地挂载 + parquet 剪枝)。

契约:
    get_daily        -> [symbol, date, open, high, low, close, volume, amount, quote_ts]
    get_adj_factors  -> [symbol, trade_date, ex_factor]        (后复权因子 hfq)
    get_minute       -> [symbol, datetime, open, high, low, close, volume, amount]
                        datetime 为 bar 结束的北京墙钟; 1 分钟 241 根/日
                        (09:30 独立集合竞价根 + 240 根连续竞价, 与 kline_minute 同口径)

口径:
    volume 上游「股」÷100 = TSP「手」; amount 元; 价格不复权。
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime

import polars as pl

from app import qdc_store
from app.data_providers.base import ProviderCapabilities, ProviderRequestError

NAME = "qdc_hist"
DISPLAY_NAME = "QDC 历史库"

_DAILY_SCHEMA = {
    "symbol": pl.Utf8,
    "date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "amount": pl.Float64,
    "quote_ts": pl.Int64,
}
_MINUTE_SCHEMA = {
    "symbol": pl.Utf8,
    "datetime": pl.Datetime("us"),
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "amount": pl.Float64,
}
_ADJ_SCHEMA = {"symbol": pl.Utf8, "trade_date": pl.Date, "ex_factor": pl.Float64}

# 单批行数预算: 上游按 symbol 排序, 每次查询都要扫一遍年文件的相关列,
# 批次太小会重复扫同一批 row group (全市场单日 5649 只按 50 只分批 = 119 次扫描 ≈ 36s,
# 合成一次只要 ~1s)。按「根数 × 标的数」估行数, 反推批次大小。
_ROW_BUDGET = 4_000_000
_BARS_PER_DAY = {"1m": 241, "5m": 48, "15m": 16, "30m": 8, "60m": 4}
_TRADING_DAYS_15Y = 3700

logger = logging.getLogger(__name__)


def availability() -> tuple[bool, str]:
    """历史库目录存在即可用; 无需 Key / 无需额外进程。"""
    root = qdc_store.root()
    if root is None:
        return False, "未配置 QDC 历史库目录 (settings.qdc_data_root / 环境变量 QDC_DATA_ROOT)"
    return True, f"ok: {root.as_posix()}"


@dataclass
class _Config:
    """轻量 config shim, 让 loader 的 provider_has_dataset 能识别本 provider。"""

    name: str = NAME
    display_name: str = DISPLAY_NAME
    datasets: dict = field(default_factory=lambda: {"daily": True, "adj_factor": True, "minute": True})
    path: None = None
    builtin: bool = True


def _as_date(value) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()[:10]
    return date.fromisoformat(text) if text else None


def _as_datetime(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    text = str(value).strip().replace("T", " ").replace("Z", "")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def _chunk_size(freq: str, start: datetime | None, end: datetime | None) -> int:
    """按行数预算反推单批标的数, 兼顾内存上限与「少扫几遍文件」。"""
    bars = _BARS_PER_DAY.get(freq, 241)
    if start is None or end is None:
        days = _TRADING_DAYS_15Y
    else:
        span = max((end - start).days, 1)
        days = max(1, int(span * 250 / 365) + 1)
    per_symbol = max(1, bars * days)
    return max(1, min(20000, _ROW_BUDGET // per_symbol))


class QdcHistProvider:
    """只读历史库。stock/etf/index 之外的资产类型返回空帧 (本库只含 A 股个股)。"""

    name = NAME
    builtin = True
    capabilities = ProviderCapabilities(instruments=True, daily=True, adj_factor=True, minute=True)

    def __init__(self) -> None:
        self.config = _Config()
        if not qdc_store.available():
            raise ProviderRequestError(availability()[1])

    def close(self) -> None:  # loader.load_all 重建注册表时调用
        pass

    # ---- 标的 ----
    def get_instruments(self, asset_type: str = "stock") -> pl.DataFrame:
        if asset_type != "stock":
            return pl.DataFrame()
        root = qdc_store.root()
        if root is None:
            return pl.DataFrame()
        with qdc_store._conn_lock, qdc_store.connect() as con:  # noqa: SLF001
            df = con.execute(f"SELECT * FROM ({qdc_store.instruments_select()}) ORDER BY symbol").pl()
        return df.select(["symbol", "code", "exchange", "asset_type", "source"])

    # ---- 日线 ----
    def get_daily(
        self,
        symbols: list[str],
        start_time=None,
        end_time=None,
        asset_type: str = "stock",
    ) -> pl.DataFrame:
        if asset_type != "stock":
            return pl.DataFrame(schema=_DAILY_SCHEMA)
        df = qdc_store.query_daily(symbols, _as_date(start_time), _as_date(end_time))
        if df.is_empty():
            return pl.DataFrame(schema=_DAILY_SCHEMA)
        return df.select(list(_DAILY_SCHEMA)).with_columns(pl.col("volume").cast(pl.Float64))

    # ---- 复权因子 ----
    def get_adj_factors(
        self,
        symbols: list[str],
        start_time=None,
        end_time=None,
        asset_type: str = "stock",
    ) -> pl.DataFrame:
        if asset_type != "stock":
            return pl.DataFrame(schema=_ADJ_SCHEMA)
        df = qdc_store.query_adj(symbols)
        if df.is_empty():
            return pl.DataFrame(schema=_ADJ_SCHEMA)
        start, end = _as_date(start_time), _as_date(end_time)
        if start is not None:
            df = df.filter(pl.col("trade_date") >= start)
        if end is not None:
            df = df.filter(pl.col("trade_date") <= end)
        return df.select(list(_ADJ_SCHEMA))

    # ---- 分钟 ----
    def get_minute(
        self,
        symbols: list[str],
        start_time=None,
        end_time=None,
        asset_type: str = "stock",
        freq: str = "1m",
        on_chunk_done=None,
    ) -> pl.DataFrame:
        if asset_type != "stock" or not symbols:
            return pl.DataFrame(schema=_MINUTE_SCHEMA)
        try:
            key = qdc_store.normalize_freq(freq)
        except ValueError as exc:
            raise ProviderRequestError(str(exc)) from exc
        start, end = _as_datetime(start_time), _as_datetime(end_time)
        total = len(symbols)
        step = _chunk_size(key, start, end)
        frames: list[pl.DataFrame] = []
        for idx in range(0, total, step):
            chunk = symbols[idx : idx + step]
            piece = qdc_store.query_minute(chunk, key, start, end)
            if not piece.is_empty():
                frames.append(piece.select(list(_MINUTE_SCHEMA)))
            if on_chunk_done is not None:
                on_chunk_done(min(idx + len(chunk), total), total)
        if not frames:
            return pl.DataFrame(schema=_MINUTE_SCHEMA)
        # 不再把 09:30 竞价根并入 09:31: TSP 的 1m 落盘口径自 2026-11-20 起
        # 就是 241 根/日, 本插件与 kline_minute 必须同口径, 否则「走 provider」
        # 和「走本地分区」两条读路径会给出不同的首根量能。
        return pl.concat(frames)
