"""当天日K的「定稿 vs 快照」口径。

两条不变式:
1. 收盘前从日K源拿到的当天行只是盘中残bar, 必须带 quote_ts 落盘, 不能被
   当成官方定稿 (否则当天收盘价会被冻在那个时刻, 实时快照再也改不动)。
2. 分区里已有 quote_ts=null 的官方行时, 实时快照不得覆盖它 (盘后手动刷新
   会带来旧价, 覆盖后那一天又被判成快照, 每次完整性扫描都要重拉)。
"""
from __future__ import annotations

from datetime import date, datetime

import polars as pl
import pytest

from app.market_time import CN_TZ
from app.services import kline_sync
from app.tickflow.repository import DataStore, KlineRepository

DAY = date(2026, 12, 3)
PREV = date(2026, 12, 2)


def _frame(day: date, symbols=("000001.SZ",), with_ts: bool = False) -> pl.DataFrame:
    df = pl.DataFrame({
        "symbol": list(symbols),
        "date": [day] * len(symbols),
        "open": [10.0] * len(symbols),
        "high": [11.0] * len(symbols),
        "low": [9.0] * len(symbols),
        "close": [10.5] * len(symbols),
        "volume": [100.0] * len(symbols),
        "amount": [1050.0] * len(symbols),
    })
    if with_ts:
        df = df.with_columns(pl.lit(1_764_000_000_000, dtype=pl.Int64).alias("quote_ts"))
    return df


@pytest.fixture
def repo(tmp_path):
    return KlineRepository(DataStore(tmp_path))


def _freeze_clock(monkeypatch, *, hour: int, minute: int = 0) -> None:
    now = datetime(2026, 12, 3, hour, minute, tzinfo=CN_TZ)
    monkeypatch.setattr(kline_sync, "cn_now", lambda: now)
    monkeypatch.setattr(kline_sync, "cn_today", lambda: DAY)


def test_premature_today_rows_marked_as_snapshot(monkeypatch):
    _freeze_clock(monkeypatch, hour=10)
    out = kline_sync._mark_premature_today(
        pl.concat([_frame(PREV), _frame(DAY)])
    )

    marked = out.filter(pl.col("date") == DAY)
    assert marked["quote_ts"].null_count() == 0
    assert out.filter(pl.col("date") == PREV)["quote_ts"].null_count() == 1


def _ts_nulls(df: pl.DataFrame) -> int:
    return df["quote_ts"].null_count() if "quote_ts" in df.columns else df.height


def test_after_close_today_rows_stay_official(monkeypatch):
    _freeze_clock(monkeypatch, hour=15, minute=40)
    out = kline_sync._mark_premature_today(_frame(DAY))
    assert _ts_nulls(out) == out.height


def test_marking_is_noop_for_past_dates(monkeypatch):
    _freeze_clock(monkeypatch, hour=10)
    out = kline_sync._mark_premature_today(_frame(PREV))
    assert _ts_nulls(out) == out.height


class _Provider:
    def __init__(self, frames):
        self.frames = frames

    def iter_daily(self, *args, **kwargs):
        yield from self.frames


def test_sync_marks_today_snapshot_before_close(monkeypatch, repo):
    _freeze_clock(monkeypatch, hour=10)
    monkeypatch.setattr(kline_sync.preferences, "get_daily_data_provider", lambda: "fuyao")
    from app.data_providers import custom

    monkeypatch.setattr(custom, "provider_has_dataset", lambda n, d: n == "fuyao" and d == "daily")
    monkeypatch.setattr(
        custom, "get_provider", lambda n: _Provider([pl.concat([_frame(PREV), _frame(DAY)])])
    )

    kline_sync.sync_and_persist_daily_batch(
        ["000001.SZ"], repo, kline_sync.CapabilitySet(),
        start_date=datetime(2026, 12, 2), end_date=datetime(2026, 12, 3, 23, 59),
    )

    today = pl.read_parquet(repo.store.data_dir / "kline_daily" / f"date={DAY}" / "part.parquet")
    prev = pl.read_parquet(repo.store.data_dir / "kline_daily" / f"date={PREV}" / "part.parquet")
    assert today["quote_ts"].null_count() == 0
    assert _ts_nulls(prev) == prev.height


def test_live_flush_keeps_settled_rows(repo):
    repo.append_daily(_frame(DAY, symbols=("000001.SZ", "000002.SZ")))  # 官方定稿

    snapshot = _frame(DAY, symbols=("000001.SZ", "000002.SZ", "000003.SZ"), with_ts=True)
    repo.flush_live_daily(snapshot)

    out = pl.read_parquet(repo.store.data_dir / "kline_daily" / f"date={DAY}" / "part.parquet")
    settled = out.filter(pl.col("quote_ts").is_null())["symbol"].sort().to_list()
    assert settled == ["000001.SZ", "000002.SZ"]
    assert out.filter(pl.col("symbol") == "000003.SZ")["quote_ts"].null_count() == 0
