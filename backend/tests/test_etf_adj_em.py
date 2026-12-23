"""东财 ETF 复权因子事件表: 解析 / 除权日口径 / 缓存 / 与 kline_sync 接线。"""
from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from app.data_providers import custom
from app.market_time import CN_TZ
from app.services import etf_adj_factor, kline_sync, preferences
from app.tickflow.capabilities import CapabilitySet
from app.tickflow.repository import DataStore, KlineRepository

DIV_HTML = """
<table>
<tr><th>年份</th><th>权益登记日</th><th>除息日</th><th>每10份分红</th><th>分红发放日</th></tr>
<tr><td>2026年</td><td>2026-01-20</td><td>2026-01-21</td><td>每10份派现金1.4300元</td><td>2026-01-26</td></tr>
<tr><td>2025年</td><td>2025-01-20</td><td>2025-01-21</td><td>每10份派现金1.4200元</td><td>2025-01-24</td></tr>
</table>
<table>
<tr><th>年份</th><th>拆分折算日</th><th>拆分类型</th><th>拆分折算比例</th></tr>
<tr><td>2013年</td><td>2013-04-03</td><td>份额折算</td><td>1:0.0100</td></tr>
</table>
"""
SPLIT_HTML = """
<table>
<tr><th>年份</th><th>权益登记日</th><th>除息日</th><th>每10份分红</th><th>分红发放日</th></tr>
<tr><td colspan="5">暂无分红信息!</td></tr>
</table>
<table>
<tr><th>年份</th><th>拆分折算日</th><th>拆分类型</th><th>拆分折算比例</th></tr>
<tr><td>2026年</td><td>2026-07-02</td><td>份额分拆</td><td>1:2.0000</td></tr>
</table>
"""
EMPTY_HTML = """
<table>
<tr><th>年份</th><th>权益登记日</th><th>除息日</th><th>每10份分红</th><th>分红发放日</th></tr>
<tr><td colspan="5">暂无分红信息!</td></tr>
</table>
<table>
<tr><th>年份</th><th>拆分折算日</th><th>拆分类型</th><th>拆分折算比例</th></tr>
<tr><td colspan="4">暂无拆分信息!</td></tr>
</table>
"""


def _bar(symbol: str, day: date, close: float) -> dict:
    return {
        "symbol": symbol, "date": day,
        "open": close, "high": close, "low": close, "close": close,
        "volume": 1000.0, "amount": close * 1000.0,
    }


def _daily_frame() -> pl.DataFrame:
    rows = [
        # 510880: 权益登记 01-20, 除息日 01-21
        _bar("510880.SH", date(2026, 1, 19), 3.179),
        _bar("510880.SH", date(2026, 1, 20), 3.217),
        _bar("510880.SH", date(2026, 1, 21), 3.057),
        _bar("510880.SH", date(2026, 1, 22), 3.077),
        # 511880: 权益登记日 = 除息日 12-30, 实际跳空在下一交易日 12-31
        _bar("511880.SH", date(2025, 12, 29), 101.195),
        _bar("511880.SH", date(2025, 12, 30), 101.192),
        _bar("511880.SH", date(2025, 12, 31), 100.075),
        _bar("511880.SH", date(2026, 1, 5), 100.055),
        # 512480: 拆分折算日 07-02, 实际跳空在下一交易日 07-03
        _bar("512480.SH", date(2026, 7, 1), 2.943),
        _bar("512480.SH", date(2026, 7, 2), 2.700),
        _bar("512480.SH", date(2026, 7, 3), 1.331),
        _bar("512480.SH", date(2026, 7, 6), 1.334),
    ]
    return pl.DataFrame(rows)


def _events_frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=etf_adj_factor.EVENT_SCHEMA)


def test_parse_fhsp_html_reads_dividend_and_split_tables():
    events = etf_adj_factor.parse_fhsp_html(DIV_HTML)
    divs = [e for e in events if e["kind"] == "dividend"]
    splits = [e for e in events if e["kind"] == "split"]
    assert len(divs) == 2
    assert divs[0]["record_date"] == date(2026, 1, 20)
    assert divs[0]["event_date"] == date(2026, 1, 21)
    assert divs[0]["value"] == pytest.approx(0.143)
    assert len(splits) == 1
    assert splits[0]["event_date"] == date(2013, 4, 3)
    assert splits[0]["value"] == pytest.approx(0.01)

    events = etf_adj_factor.parse_fhsp_html(SPLIT_HTML)
    assert [e["kind"] for e in events] == ["split"]
    assert events[0]["value"] == pytest.approx(2.0)
    assert etf_adj_factor.parse_fhsp_html(EMPTY_HTML) == []


def test_derive_adj_factors_event_dates_and_formulas():
    daily = _daily_frame()
    events = _events_frame([
        {"symbol": "510880.SH", "kind": "dividend",
         "record_date": date(2026, 1, 20), "event_date": date(2026, 1, 21), "value": 0.143},
        {"symbol": "511880.SH", "kind": "dividend",
         "record_date": date(2025, 12, 30), "event_date": date(2025, 12, 30), "value": 1.1553},
        {"symbol": "512480.SH", "kind": "split",
         "record_date": None, "event_date": date(2026, 7, 2), "value": 2.0},
        # 早于本地历史起点: 跳过
        {"symbol": "512480.SH", "kind": "split",
         "record_date": None, "event_date": date(2020, 11, 9), "value": 0.6945},
    ])
    out = etf_adj_factor.derive_adj_factors(
        ["510880.SH", "511880.SH", "512480.SH"], events, daily,
        start_date=date(2025, 11, 17), end_date=date(2026, 12, 19),
    )
    got = {(r["symbol"], r["trade_date"]): r for r in out.iter_rows(named=True)}
    assert set(got) == {
        ("510880.SH", date(2026, 1, 21)),
        ("511880.SH", date(2025, 12, 31)),
        ("512480.SH", date(2026, 7, 3)),
    }
    div = got[("510880.SH", date(2026, 1, 21))]
    assert div["ex_factor"] == pytest.approx(3.217 / (3.217 - 0.143))
    assert div["dividend"] == pytest.approx(0.143)
    assert div["prev_close"] == pytest.approx(3.217)

    money = got[("511880.SH", date(2025, 12, 31))]
    assert money["prev_close"] == pytest.approx(101.192)
    assert money["ex_factor"] == pytest.approx(101.192 / (101.192 - 1.1553))

    split = got[("512480.SH", date(2026, 7, 3))]
    assert split["ex_factor"] == pytest.approx(2.0)
    assert split["dividend"] is None
    assert split["prev_close"] == pytest.approx(2.7)


def test_derive_adj_factors_window_filter_and_misdated_guard():
    daily = _daily_frame()
    events = _events_frame([
        {"symbol": "510880.SH", "kind": "dividend",
         "record_date": date(2026, 1, 20), "event_date": date(2026, 1, 21), "value": 0.143},
        {"symbol": "512480.SH", "kind": "split",
         "record_date": None, "event_date": date(2026, 7, 2), "value": 2.0},
        # 日期放错: 如果直接挂在 07-01 上, 复权后涨跌幅会异常被剔除
        {"symbol": "512480.SH", "kind": "split",
         "record_date": None, "event_date": date(2026, 6, 30), "value": 2.0},
    ])
    out = etf_adj_factor.derive_adj_factors(
        ["510880.SH", "512480.SH"], events, daily,
        start_date=date(2026, 1, 1), end_date=date(2026, 12, 19),
    )
    rows = {(r["symbol"], r["trade_date"]) for r in out.iter_rows(named=True)}
    assert rows == {
        ("510880.SH", date(2026, 1, 21)),
        ("512480.SH", date(2026, 7, 3)),
    }


def _repo_with_daily(tmp_path: Path) -> KlineRepository:
    repo = KlineRepository(DataStore(tmp_path))
    repo.append_etf_daily(_daily_frame())
    return repo


def test_sync_etf_adj_factors_cache_refresh_and_failure_retention(tmp_path, monkeypatch):
    repo = _repo_with_daily(tmp_path)
    calls: list[str] = []
    pages = {"510880.SH": DIV_HTML, "512480.SH": SPLIT_HTML}

    def fetcher(symbol: str) -> str:
        calls.append(symbol)
        return pages.get(symbol, EMPTY_HTML)

    monkeypatch.setattr(etf_adj_factor, "_RETRY_DELAYS", ())
    monkeypatch.setattr(etf_adj_factor, "_RATE", 1000.0)
    start = datetime(2025, 11, 17, tzinfo=CN_TZ)
    end = datetime(2026, 12, 19, 16, tzinfo=CN_TZ)
    symbols = ["510880.SH", "512480.SH"]

    first = etf_adj_factor.sync_etf_adj_factors(
        tmp_path, symbols, start, end, fetcher=fetcher, ttl_hours=72,
    )
    assert first.height == 2
    assert sorted(calls) == sorted(symbols)
    events_path, meta_path = etf_adj_factor._cache_paths(tmp_path)
    assert events_path.exists() and meta_path.exists()
    meta_before = pl.read_parquet(meta_path).sort("symbol")

    # 第二次命中缓存, 不再请求
    calls.clear()
    second = etf_adj_factor.sync_etf_adj_factors(
        tmp_path, symbols, start, end, fetcher=fetcher, ttl_hours=72,
    )
    assert second.height == 2
    assert calls == []

    # 强制刷新时其中一只失败: 旧事件保留, fetched_ts 不更新
    def failing(symbol: str) -> str:
        calls.append(symbol)
        if symbol == "512480.SH":
            raise RuntimeError("boom")
        return pages[symbol]

    calls.clear()
    third = etf_adj_factor.sync_etf_adj_factors(
        tmp_path, symbols, start, end, fetcher=failing, force=True,
    )
    assert third.height == 2
    assert sorted(calls) == sorted(symbols)
    meta_after = pl.read_parquet(meta_path).sort("symbol")
    assert meta_after.filter(pl.col("symbol") == "512480.SH")["fetched_ts"][0] == (
        meta_before.filter(pl.col("symbol") == "512480.SH")["fetched_ts"][0]
    )
    assert meta_after.filter(pl.col("symbol") == "510880.SH")["fetched_ts"][0] > (
        meta_before.filter(pl.col("symbol") == "510880.SH")["fetched_ts"][0]
    )
    repo.store.close()


def test_sync_etf_adj_factors_without_local_daily_skips_network(tmp_path):
    called = []
    out = etf_adj_factor.sync_etf_adj_factors(
        tmp_path, ["510880.SH"], None, None,
        fetcher=lambda s: called.append(s) or EMPTY_HTML,
    )
    assert out.is_empty()
    assert called == []


def test_kline_sync_uses_em_event_table_when_provider_has_no_etf_factors(tmp_path, monkeypatch):
    repo = _repo_with_daily(tmp_path)
    empty = pl.DataFrame(
        schema={"symbol": pl.String, "trade_date": pl.Date, "ex_factor": pl.Float64}
    )

    class _EmptyETF:
        def get_adj_factors(
            self, symbols, start_time, end_time, asset_type="stock", on_chunk_done=None
        ):
            assert asset_type == "etf"
            return empty

    monkeypatch.setattr(preferences, "get_adj_factor_provider", lambda: "fuyao")
    monkeypatch.setattr(
        custom, "provider_has_dataset",
        lambda name, dataset: name == "fuyao" and dataset == "adj_factor",
    )
    monkeypatch.setattr(custom, "get_provider", lambda name: _EmptyETF())
    monkeypatch.setattr(
        kline_sync, "get_client",
        lambda: SimpleNamespace(klines=SimpleNamespace(ex_factors=lambda *a, **k: pytest.fail(
            "无原生权限时不应回退 TickFlow"
        ))),
    )
    calls: list[str] = []

    def fetcher(symbol: str) -> str:
        calls.append(symbol)
        return {"510880.SH": DIV_HTML, "512480.SH": SPLIT_HTML}.get(symbol, EMPTY_HTML)

    monkeypatch.setattr(etf_adj_factor, "_http_fetch", fetcher)
    monkeypatch.setattr(etf_adj_factor, "_RETRY_DELAYS", ())
    monkeypatch.setattr(etf_adj_factor, "_RATE", 1000.0)

    start = datetime(2025, 11, 17, tzinfo=CN_TZ)
    end = datetime(2026, 12, 19, 16, tzinfo=CN_TZ)
    symbols = ["510880.SH", "512480.SH"]

    written, affected = kline_sync.sync_adj_factor(
        symbols, repo, CapabilitySet(), start_time=start, end_time=end,
        asset_type="etf",
        metadata={"etf_scope": "test-scope", "etf_from": "2025-11-17", "etf_through": "2026-12-19"},
    )
    assert written == 2
    assert affected == sorted(symbols)
    assert sorted(calls) == sorted(symbols)
    stored = pl.read_parquet(tmp_path / "adj_factor_etf" / "all.parquet")
    assert stored.height == 2
    assert set(stored["symbol"].to_list()) == set(symbols)
    meta = pl.read_parquet_metadata(tmp_path / "adj_factor_etf" / "all.parquet")
    assert meta.get("etf_scope") == "test-scope"

    # 再跑一次: 无新事件不重复合并
    written2, affected2 = kline_sync.sync_adj_factor(
        symbols, repo, CapabilitySet(), start_time=start, end_time=end, asset_type="etf",
    )
    assert (written2, affected2) == (0, [])
    repo.store.close()
