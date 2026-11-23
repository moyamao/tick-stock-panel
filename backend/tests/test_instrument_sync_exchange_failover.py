"""标的维表同步: 单个交易所拉取失败时不得丢数据。

回归背景: tickflow get_instruments 偶发单所 503（2026-11-23 09:10 深市与北交所
同时 503）。旧实现把当日拿到的 SH 2469 行直接整表覆盖，深市 3068 只 + 北交所
356 只标的从维表整体消失，前端大面积「只有代码没有名字」，且策略筛不出深市标的。

修复: 记录每个交易所的成败，失败所从上一版维表继承；全部失败则完全不写盘。
"""
from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from app.services import instrument_sync as isync


def _write_existing(data_dir: Path) -> None:
    out = data_dir / "instruments"
    out.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "symbol": ["600000.SH", "000001.SZ", "920001.BJ"],
        "name": ["浦发银行", "平安银行", "纬达光电"],
        "code": ["600000", "000001", "920001"],
        "exchange": ["SH", "SZ", "BJ"],
        "region": ["CN", "CN", "CN"],
        "type": ["stock"] * 3,
        "listing_date": ["1999-11-10", "1991-04-03", "2023-01-01"],
        "total_shares": [2.9e10, 1.9e10, 1.0e8],
        "float_shares": [2.9e10, 1.9e10, 1.0e8],
        "tick_size": [0.01, 0.01, 0.01],
        "limit_up": [11.0, 12.0, 11.0],
        "limit_down": [9.0, 10.0, 9.0],
    }).write_parquet(out / "instruments.parquet")


def _instrument(symbol: str) -> dict:
    code, ex = symbol.split(".")
    return {
        "symbol": symbol, "name": f"名称{code}", "code": code, "exchange": ex,
        "region": "CN", "type": "stock", "ext": {},
    }


class _FakeExchanges:
    def __init__(self, behave: dict[str, object]) -> None:
        self._behave = behave

    def get_instruments(self, ex: str, instrument_type: str = "stock"):
        val = self._behave.get(ex)
        if isinstance(val, Exception):
            raise val
        return val


class _FakeClient:
    def __init__(self, behave: dict[str, object]) -> None:
        self.exchanges = _FakeExchanges(behave)


def _patch_tickflow(monkeypatch, behave: dict[str, object]) -> None:
    monkeypatch.setattr(isync, "_fetch_instruments_via_provider", lambda: None)
    monkeypatch.setattr(isync, "get_client", lambda: _FakeClient(behave))
    monkeypatch.setattr(isync.tf_client, "current_mode", lambda: "free")


_503 = RuntimeError("<html><body><h1>503 Service Unavailable</h1></body></html>")


def test_partial_exchange_failure_carries_over_previous_rows(tmp_path, monkeypatch) -> None:
    """SZ/BJ 503 时, 上一版维表里这两个所的标的必须原样保留。"""
    _write_existing(tmp_path)
    _patch_tickflow(monkeypatch, {
        "SH": [_instrument("600000.SH"), _instrument("600519.SH")],
        "SZ": _503,
        "BJ": _503,
    })

    isync.sync_instruments(tmp_path)

    df = pl.read_parquet(tmp_path / "instruments" / "instruments.parquet")
    by_symbol = {r["symbol"]: r for r in df.to_dicts()}
    # SH 用当日新数据
    assert "600519.SH" in by_symbol
    # SZ/BJ 从旧表继承, 名称与股本都在
    assert by_symbol["000001.SZ"]["name"] == "平安银行"
    assert by_symbol["000001.SZ"]["float_shares"] == pytest.approx(1.9e10)
    assert by_symbol["920001.BJ"]["name"] == "纬达光电"
    assert df.filter(pl.col("name").is_null()).height == 0


def test_empty_exchange_response_treated_as_failure(tmp_path, monkeypatch) -> None:
    """接口返回空列表 (不抛异常) 同样视为失败, 不能把该所标的清空。"""
    _write_existing(tmp_path)
    _patch_tickflow(monkeypatch, {
        "SH": [_instrument("600000.SH")],
        "SZ": [],
        "BJ": None,
    })

    isync.sync_instruments(tmp_path)

    df = pl.read_parquet(tmp_path / "instruments" / "instruments.parquet")
    assert df.filter(pl.col("symbol") == "000001.SZ").height == 1
    assert df.filter(pl.col("symbol") == "920001.BJ").height == 1


def test_all_exchanges_failed_keeps_previous_table(tmp_path, monkeypatch) -> None:
    """三所全挂: 返回值 0, 且原维表一个字节都不改。"""
    _write_existing(tmp_path)
    path = tmp_path / "instruments" / "instruments.parquet"
    before = path.read_bytes()
    _patch_tickflow(monkeypatch, {"SH": _503, "SZ": _503, "BJ": _503})

    assert isync.sync_instruments(tmp_path) == 0
    assert path.read_bytes() == before


def test_successful_exchange_not_overridden_by_stale_rows(tmp_path, monkeypatch) -> None:
    """成功的交易所必须用当日数据, 不能被旧行「继承」覆盖掉。"""
    _write_existing(tmp_path)
    fresh = _instrument("600000.SH")
    fresh["name"] = "浦发银行(新)"
    _patch_tickflow(monkeypatch, {
        "SH": [fresh], "SZ": [_instrument("000001.SZ")], "BJ": _503,
    })

    isync.sync_instruments(tmp_path)

    df = pl.read_parquet(tmp_path / "instruments" / "instruments.parquet")
    sh = df.filter(pl.col("symbol") == "600000.SH")
    assert sh.height == 1
    assert sh["name"][0] == "浦发银行(新)"
