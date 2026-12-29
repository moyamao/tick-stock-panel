"""速涨事件 MySQL 落库层的纯逻辑测试 (不连真库)。"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pytest

from app.services import fast_rise_store as store


class _FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, args=None):
        self.conn.executed.append((sql, args))

    def executemany(self, sql, rows):
        self.conn.batches.append((sql, list(rows)))


class _FakeConn:
    def __init__(self):
        self.executed: list = []
        self.batches: list = []
        self.closed = False

    def cursor(self):
        return _FakeCursor(self)

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def _reset_store(monkeypatch):
    monkeypatch.setattr(store, "_state", {"fail_until": 0.0})
    yield


def test_ddl_has_idempotent_unique_key():
    assert "UNIQUE KEY uk_fast_rise_event (market, trade_date, ts_ms, symbol)" in store._DDL
    assert store.TABLE == "fast_rise_event"
    assert "ON DUPLICATE KEY UPDATE" in store._INSERT_SQL


def test_build_rows_normalizes_cn_pct_to_percent_points():
    ev = {
        "ts": 1796953969000, "symbol": "002123.SZ", "name": "梦网科技",
        "price": 8.14, "window_ret": 0.0252, "change_pct": 0.00123001,
        "amount": 123456789.0, "amount_rank": 71, "day_kind": "强势延续", "tags": ["强+", "大票"],
        "window_minutes": 1, "candidate_rank": 2, "sector_name": "数字货币",
        "tier": "强+", "sector_rapid_count": 2, "sector_window_ret": 0.0233,
        "sector_day_pct": -0.0096, "sector_median": 0.0019, "intraday_only": False,
    }
    rows = store._build_rows("cn", "2026-12-18", [ev], currency="CNY")
    assert len(rows) == 1
    row = dict(zip(store._COLS, rows[0], strict=False))
    assert row["market"] == "cn" and row["trade_date"] == "2026-12-18"
    assert row["change_pct"] == pytest.approx(0.123, abs=1e-4)  # 0.00123 → 0.123 百分点
    assert row["window_ret"] == pytest.approx(0.0252, abs=1e-6)
    assert row["amount_rank"] == 71  # 成交额门槛的排名落库, 回测可验证过滤条件
    assert row["tags"] == "强+,大票"
    assert row["currency"] == "CNY"
    assert row["candidate_rank"] == 2
    assert row["sector_name"] == "数字货币" and row["tier"] == "强+"
    assert row["intraday_only"] == 0
    assert row["sector_rapid_count"] == 2


def test_build_rows_hk_us_keep_percent_points_and_null_sector_fields():
    ev = {
        "ts": 1797570913000, "symbol": "03625", "name": "傅里叶",
        "price": 64.4, "window_ret": 0.0255, "change_pct": 29.84,
        "amount": 303875998.0, "day_kind": "强势延续", "tags": [],
        "window_minutes": 1,
    }
    rows = store._build_rows("hk", "2026-12-18", [ev, ev], currency="HKD")
    assert len(rows) == 2
    first = dict(zip(store._COLS, rows[0], strict=False))
    second = dict(zip(store._COLS, rows[1], strict=False))
    assert first["change_pct"] == pytest.approx(29.84, abs=1e-4)  # 港股已是百分点, 不再 ×100
    assert first["candidate_rank"] == 1 and second["candidate_rank"] == 2  # 同轮 (同秒) 内顺序即排名
    assert first["sector_name"] is None and first["tier"] is None
    assert first["intraday_only"] is None
    assert first["tags"] == ""
    assert first["amount_rank"] is None  # 无排名 (历史事件) 写 NULL


def test_build_rows_rank_resets_per_round_when_backfilling_day():
    evs = [
        {"ts": 1797570913000, "symbol": "03625", "price": 1.0},
        {"ts": 1797570913001, "symbol": "01952", "price": 1.0},
        {"ts": 1797571000000, "symbol": "01333", "price": 1.0},  # 下一轮
    ]
    rows = store._build_rows("hk", "2026-12-18", evs, currency="HKD")
    ranks = [dict(zip(store._COLS, r, strict=False))["candidate_rank"] for r in rows]
    assert ranks == [1, 2, 1]


def test_build_rows_skips_invalid_and_unknown_market():
    assert store._build_rows("jp", "2026-12-18", [{"ts": 1, "symbol": "X"}]) == []
    assert store._build_rows("hk", "", [{"ts": 1, "symbol": "X"}]) == []
    bad = [
        {"ts": 0, "symbol": "03625"},
        {"ts": 1797570913000, "symbol": ""},
        "not-a-dict",
        {"ts": 1797570913001, "symbol": "01952", "price": "abc", "change_pct": None},
    ]
    rows = store._build_rows("hk", "2026-12-18", bad)
    assert len(rows) == 1
    row = dict(zip(store._COLS, rows[0], strict=False))
    assert row["symbol"] == "01952" and row["price"] == 0.0 and row["change_pct"] == 0.0


def test_save_events_writes_with_upsert_sql(monkeypatch):
    conn = _FakeConn()
    monkeypatch.setattr(store, "_connect", lambda: (conn, None))
    evs = [
        {"ts": 1797570913000, "symbol": "03625", "name": "傅里叶", "price": 64.4,
         "window_ret": 0.0255, "change_pct": 29.84, "amount": 3e8, "day_kind": "强势延续"},
        {"ts": 1797570913001, "symbol": "01952", "name": "云顶新耀", "price": 22.04,
         "window_ret": 0.0223, "change_pct": 5.15, "amount": 1e8, "day_kind": "强势延续"},
    ]
    assert store.save_events("hk", "2026-12-18", evs, currency="HKD") is True
    assert len(conn.batches) == 1
    sql, rows = conn.batches[0]
    assert "ON DUPLICATE KEY UPDATE" in sql
    assert len(rows) == 2 and conn.closed


def test_save_events_returns_false_on_connect_or_write_failure(monkeypatch):
    ev = [{"ts": 1797570913000, "symbol": "03625", "price": 1.0}]
    monkeypatch.setattr(store, "_connect", lambda: (None, "down"))
    assert store.save_events("hk", "2026-12-18", ev) is False

    class _BoomConn(_FakeConn):
        def cursor(self):
            raise RuntimeError("boom")

    monkeypatch.setattr(store, "_connect", lambda: (_BoomConn(), None))
    assert store.save_events("hk", "2026-12-18", ev) is False
    assert store._state["fail_until"] > 0  # 写失败进入退避

    # 空事件不发连接
    assert store.save_events("hk", "2026-12-18", []) is True


def test_backfill_state_file_is_idempotent_and_ignores_missing(monkeypatch):
    saved: list = []
    monkeypatch.setattr(
        store, "save_events",
        lambda m, d, evs, currency="": saved.append((m, d, len(evs), currency)) or True,
    )
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "fast_rise_state.json"
        p.write_text(json.dumps({
            "date": "2026-12-18",
            "events": [
                {"ts": 1797570913000, "symbol": "03625", "price": 64.4},
                {"ts": 1797570913001, "symbol": "01952", "price": 22.04},
            ],
        }), encoding="utf-8")
        assert store.backfill_state_file("hk", p, "HKD") == 2
        assert saved == [("hk", "2026-12-18", 2, "HKD")]
        assert store.backfill_state_file("hk", Path(td) / "nope.json", "HKD") == 0
        # 当日无事件
        p.write_text(json.dumps({"date": "2026-12-18", "events": []}), encoding="utf-8")
        assert store.backfill_state_file("hk", p, "HKD") == 0
        # 写库失败返回 0
        monkeypatch.setattr(store, "save_events", lambda *a, **k: False)
        p.write_text(json.dumps({
            "date": "2026-12-18", "events": [{"ts": 1797570913000, "symbol": "03625"}],
        }), encoding="utf-8")
        assert store.backfill_state_file("hk", p, "HKD") == 0


def test_layer_column_and_inference():
    """layer 列: 显式传入优先；旧事件缺失时按 window_ret >=2% 推断 trade / observe。"""
    assert "layer" in store._COLS
    assert "layer VARCHAR(12)" in store._DDL
    assert any(col == "layer" for col, _ in store._ALTERS)
    assert "SET layer = CASE WHEN window_ret >= 0.02 THEN 'trade' ELSE 'observe' END" in store._BACKFILL_LAYER_SQL
    evs = [
        {"ts": 1797570913000, "symbol": "03625", "price": 1.0, "window_ret": 0.012},
        {"ts": 1797570913001, "symbol": "01952", "price": 1.0, "window_ret": 0.021},
        {"ts": 1797570913002, "symbol": "01333", "price": 1.0, "window_ret": 0.012,
         "layer": "trade"},
    ]
    rows = [dict(zip(store._COLS, r, strict=False)) for r in
            store._build_rows("hk", "2026-12-18", evs, currency="HKD")]
    assert [r["layer"] for r in rows] == ["observe", "trade", "trade"]
    assert "layer=COALESCE(VALUES(layer), layer)" in store._INSERT_SQL
