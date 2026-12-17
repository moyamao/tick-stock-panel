"""旧格式分片不得让修补重算误判; 已就绪的残留状态标记必须能自愈。

2026-12-01 的整站阻塞由两件事叠加而成:
  1. `part-hist-*.parquet` 老分片没有 date 列, 按固定 schema 扫描后全历史冒出
     数百万行「日期缺失」, 修补重算被自己的校验挡死;
  2. 修补在重算阶段中断, 走不到 complete(), 状态文件里的「待重算」标记留到次日,
     `assert_usable` 直接停掉全站计算, 而启动自检只扫分区、不看标记, 无法自愈。
"""
from __future__ import annotations

from datetime import date, datetime

import polars as pl
import pytest

from app.indicators import pipeline
from app.market_time import CN_TZ
from app.services import daily_health, data_integrity, preferences
from app.tickflow.repository import DataStore, KlineRepository

DAY = date(2026, 11, 30)
PREV = date(2026, 11, 27)
A, B = "600001.SH", "600002.SH"
LEGACY_ONLY = "900001.SH"


def daily_frame(day: date = DAY, symbols=(A, B), *, quote_ts: int | None = None) -> pl.DataFrame:
    prices = [10.0 + i for i in range(len(symbols))]
    frame = pl.DataFrame({
        "symbol": list(symbols), "date": [day] * len(symbols),
        "open": prices, "high": [p + 1 for p in prices],
        "low": [p - 1 for p in prices], "close": prices,
        "volume": [100.0] * len(symbols), "amount": [1000.0] * len(symbols),
    })
    return frame.with_columns(pl.lit(quote_ts, dtype=pl.Int64).alias("quote_ts"))


def write_part(root, table: str, day: date, frame: pl.DataFrame, name: str = "part.parquet") -> None:
    part = root / table / f"date={day}"
    part.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(part / name)


def intraday_ms(day: date, hour: int = 10) -> int:
    return int(datetime(day.year, day.month, day.day, hour, tzinfo=CN_TZ).timestamp() * 1000)


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setattr(preferences, "load", lambda: {})
    return tmp_path


def test_scan_fills_date_from_partition_dir_for_legacy_shards(root):
    write_part(root, "kline_daily", DAY, daily_frame())
    legacy = root / "kline_daily" / f"date={PREV}"
    legacy.mkdir(parents=True)
    # 旧分片: 没有 date 列, 且带着现代主文件里没有的标的
    daily_frame(PREV, symbols=(A, LEGACY_ONLY)).drop("date").write_parquet(legacy / "part-hist-0.parquet")

    files = sorted((root / "kline_daily").glob("date=*/*.parquet"))
    scanned = pipeline._scan_daily_partitioned(files).collect()

    assert scanned["date"].null_count() == 0
    assert set(scanned["date"].unique().to_list()) == {DAY, PREV}
    assert LEGACY_ONLY in scanned["symbol"].to_list()
    assert data_integrity.invalid_daily_rows(scanned).is_empty()


def test_recompute_publishes_when_legacy_shards_are_present(root, monkeypatch):
    repo = KlineRepository(DataStore(root))
    monkeypatch.setattr(repo, "get_instruments_asset", lambda _: pl.DataFrame())
    try:
        write_part(root, "kline_daily", PREV, daily_frame(PREV))
        write_part(root, "kline_daily", DAY, daily_frame(DAY))
        legacy = root / "kline_daily" / f"date={PREV}"
        daily_frame(PREV, symbols=(LEGACY_ONLY,)).drop("date").write_parquet(legacy / "part-hist-0.parquet")

        written = pipeline.recompute_daily_symbols(repo, "stock", start=DAY, symbols=[A])

        assert written > 0
        published = pl.read_parquet(root / "kline_daily_enriched" / f"date={DAY}" / "part.parquet")
        assert published.filter(pl.col("symbol") == A).height == 1
    finally:
        repo.store.db.close()


def test_reconcile_clears_marker_when_partitions_are_ready(root):
    write_part(root, "kline_daily", DAY, daily_frame())
    write_part(root, "kline_daily_enriched", DAY, daily_frame())
    issue = data_integrity.IntegrityIssue(DAY, "kline_daily", "snapshot", symbols=(A,))
    # 盘中落盘 → 登记快照; 收盘后分区已被权威数据覆盖, 只剩「待重算」标记
    daily_health.record_scan(root, [issue], assets=["stock"], start=DAY, end=DAY)
    daily_health.record_scan(root, [], assets=["stock"], start=DAY, end=DAY)
    entries = daily_health.snapshot(root)["entries"]
    assert [(e["needs_raw"], e["needs_enriched"]) for e in entries] == [(False, True)]
    with pytest.raises(daily_health.DailyIntegrityError):
        daily_health.assert_usable(root, "stock")

    assert daily_health.reconcile(root) == [f"stock:{DAY.isoformat()}"]

    assert daily_health.snapshot(root)["entries"] == []
    daily_health.assert_usable(root, "stock")  # 不再抛错


def test_reconcile_keeps_marker_while_partition_is_still_a_snapshot(root):
    # 仍有窗口内实时行且没有权威行 → 分区确实是盘中快照, 不能解除
    write_part(root, "kline_daily", DAY, daily_frame(quote_ts=intraday_ms(DAY)))
    write_part(root, "kline_daily_enriched", DAY, daily_frame())
    daily_health.record_scan(
        root, [data_integrity.IntegrityIssue(DAY, "kline_daily", "snapshot", symbols=(A, B))],
        assets=["stock"], start=DAY, end=DAY,
    )

    assert daily_health.reconcile(root) == []
    with pytest.raises(daily_health.DailyIntegrityError):
        daily_health.assert_usable(root, "stock")


def test_reconcile_keeps_marker_when_enriched_partition_is_missing(root):
    write_part(root, "kline_daily", DAY, daily_frame())
    daily_health.record_scan(
        root, [data_integrity.IntegrityIssue(DAY, "kline_daily", "snapshot", symbols=(A,))],
        assets=["stock"], start=DAY, end=DAY,
    )

    assert daily_health.reconcile(root) == []
    assert daily_health.snapshot(root)["entries"]


def test_pipeline_publish_releases_pending_markers(root, monkeypatch):
    write_part(root, "kline_daily", DAY, daily_frame())
    write_part(root, "kline_daily_enriched", DAY, daily_frame())
    daily_health.record_scan(root, [], assets=["stock"], start=DAY, end=DAY)
    daily_health.record_scan(
        root, [data_integrity.IntegrityIssue(DAY, "kline_daily", "snapshot", symbols=(A,))],
        assets=["stock"], start=DAY, end=DAY,
    )
    daily_health.record_scan(root, [], assets=["stock"], start=DAY, end=DAY)
    assert daily_health.snapshot(root)["entries"]
    monkeypatch.setattr(pipeline, "_run_pipeline_impl", lambda **_kwargs: 0)

    pipeline.run_pipeline(data_dir=root)

    assert daily_health.snapshot(root)["entries"] == []


def _fake_compute_enriched(raw: pl.DataFrame, **_kwargs) -> pl.DataFrame:
    return raw.with_columns(
        pl.col("close").alias("raw_close"),
        pl.col("high").alias("raw_high"),
        pl.col("low").alias("raw_low"),
        pl.lit(None, dtype=pl.Float64).alias("turnover_rate"),
        pl.lit(0, dtype=pl.UInt32).alias("consecutive_limit_ups"),
        pl.lit(0, dtype=pl.UInt32).alias("consecutive_limit_downs"),
    )


def test_full_rebuild_writes_legacy_only_symbols_into_dated_partitions(root, monkeypatch):
    """全量重建: 只存在于旧格式分片的标的必须落进 date= 正常分区, 不能掉进 date=None。

    修复前主流程用 rglob + 固定 schema 扫描, 旧分片的 date 全为 null:
    这些标的会在写完分区后从所有正常日期里消失, 并在 enriched 树下多出
    一个 date=None 的脏分区。
    """
    write_part(root, "kline_daily", PREV, daily_frame(PREV))
    write_part(root, "kline_daily", DAY, daily_frame(DAY))
    legacy = root / "kline_daily" / f"date={PREV}"
    daily_frame(PREV, symbols=(LEGACY_ONLY,)).drop("date").write_parquet(
        legacy / "part-hist-0.parquet"
    )
    monkeypatch.setattr(pipeline, "compute_enriched", _fake_compute_enriched)

    written = pipeline.run_pipeline(data_dir=root)

    assert written > 0
    prev = pl.read_parquet(root / "kline_daily_enriched" / f"date={PREV}" / "part.parquet")
    assert LEGACY_ONLY in prev["symbol"].to_list()
    assert prev["date"].null_count() == 0
    assert not (root / "kline_daily_enriched" / "date=None").exists()


def test_new_date_increment_reads_legacy_shard_dates(root, monkeypatch):
    """增量模式: 新日期目录里只有「无 date 列」的旧分片, 也必须算出 enriched。"""
    legacy = root / "kline_daily" / f"date={PREV}"
    legacy.mkdir(parents=True)
    daily_frame(PREV, symbols=(A, LEGACY_ONLY)).drop("date").write_parquet(
        legacy / "part-hist-0.parquet"
    )
    write_part(root, "kline_daily", DAY, daily_frame(DAY))
    write_part(root, "kline_daily_enriched", DAY, daily_frame(DAY))
    monkeypatch.setattr(pipeline, "compute_enriched", _fake_compute_enriched)

    written = pipeline.run_pipeline(data_dir=root, new_dates_only=True)

    assert written == 2
    prev = pl.read_parquet(root / "kline_daily_enriched" / f"date={PREV}" / "part.parquet")
    assert set(prev["symbol"].to_list()) == {A, LEGACY_ONLY}
    assert prev["date"].unique().to_list() == [PREV]
