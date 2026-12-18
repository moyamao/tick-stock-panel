"""港股日内曲线 MySQL 落库层的纯逻辑测试 (不连真库)。"""

from __future__ import annotations

import pytest

from app.services import hk_curve_store as store


class _FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._last_many = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, args=None):
        self.conn.executed.append((sql, args))

    def executemany(self, sql, rows):
        self.conn.batches.append((sql, list(rows)))

    def fetchall(self):
        return list(self.conn.rows)


class _FakeConn:
    def __init__(self, rows=()):
        self.rows = rows
        self.executed: list = []
        self.batches: list = []
        self.closed = False

    def cursor(self):
        return _FakeCursor(self)

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def _reset_store(monkeypatch):
    monkeypatch.setattr(store, "_state", {"fail_until": 0.0, "cfg_mtime": None, "cfg": None})
    yield


def test_mysql_config_reads_section_from_env(monkeypatch):
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as td:
        env = Path(td) / ".env"
        env.write_text(
            "# comment\n[mysql]\nhost = 1.2.3.4\nport = 3306\nuser = u\npass = p#x\ndb = stock\n\n[other]\na = 1\n",
            encoding="utf-8",
        )
        monkeypatch.setattr(store, "_ENV_PATH", env)
        cfg = store.mysql_config()
        assert cfg == {"host": "1.2.3.4", "port": "3306", "user": "u", "pass": "p#x", "db": "stock"}


def test_mysql_config_missing_section_returns_none(monkeypatch):
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as td:
        env = Path(td) / ".env"
        env.write_text("DATA_DIR=./data\n", encoding="utf-8")
        monkeypatch.setattr(store, "_ENV_PATH", env)
        assert store.mysql_config() is None
        monkeypatch.setattr(store, "_ENV_PATH", Path(td) / "nope.env")
        assert store.mysql_config() is None


def test_save_curve_days_upserts_all_points(monkeypatch):
    conn = _FakeConn()
    monkeypatch.setattr(store, "_connect", lambda: (conn, None))
    curve = [i / 330 for i in range(331)]
    curve[-1] = 1.0
    ok = store.save_curve_days({"HSI": {"2026-12-17": curve}})
    assert ok is True
    assert conn.closed is True
    assert len(conn.batches) == 1
    sql, rows = conn.batches[0]
    assert "ON DUPLICATE KEY UPDATE" in sql
    assert len(rows) == 331
    assert rows[0] == ("HSI", "2026-12-17", 0, 0.0, "eastmoney_trends2")
    assert rows[-1] == ("HSI", "2026-12-17", 330, 1.0, "eastmoney_trends2")


def test_save_curve_days_skips_incomplete_curves(monkeypatch):
    conn = _FakeConn()
    monkeypatch.setattr(store, "_connect", lambda: (conn, None))
    assert store.save_curve_days({"HSI": {"2026-12-17": [0.5] * 10}}) is True
    assert conn.batches == []  # 点数不对的残缺曲线不写库


def test_save_curve_days_returns_false_when_db_unavailable(monkeypatch):
    monkeypatch.setattr(store, "_connect", lambda: (None, "boom"))
    curve = [i / 330 for i in range(331)]
    assert store.save_curve_days({"HSI": {"2026-12-17": curve}}) is False


def test_load_curve_days_groups_by_code_and_drops_partial_day(monkeypatch):
    from datetime import date

    curve = [round(i / 330, 6) for i in range(331)]
    curve[-1] = 1.0
    rows = [("HSI", date(2026, 12, 17), i, curve[i]) for i in range(331)]
    rows += [("HSI", date(2026, 12, 16), i, curve[i]) for i in range(200)]  # 残缺日
    rows += [("HSI", date(2026, 12, 15), i, curve[i]) for i in range(331)]
    conn = _FakeConn(rows=rows)
    monkeypatch.setattr(store, "_connect", lambda: (conn, None))
    out = store.load_curve_days(limit_days=20)
    assert sorted(out["HSI"]) == ["2026-12-15", "2026-12-17"]
    assert out["HSI"]["2026-12-17"][330] == 1.0
    assert len(out["HSI"]["2026-12-17"]) == 331
    # limit_days 只保留最近 N 个完整日
    out1 = store.load_curve_days(limit_days=1)
    assert list(out1["HSI"]) == ["2026-12-17"]
