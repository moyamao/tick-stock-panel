"""日内累积占比曲线的查表与守卫。

重点验证三件事：
1. 插值口径与 `volume_stats` 的 seq 一致（09:30=0、16:00=390）
2. 曲线缺失或时点太早时**返回 None 而不是退化成线性折算**
3. share 单调不减（曲线是累计量，倒退一定是数据坏了）
"""
from __future__ import annotations

from datetime import datetime

import pytest

from app.services import us_intraday_curve as uc


def _linear_curve() -> tuple[float, ...]:
    """share = seq/390 的直线：seq=195 时恰好 50%，便于验算。"""
    return tuple(i / 390 for i in range(391))


@pytest.fixture
def curve(monkeypatch):
    state = {"mtime": 1, "curves": {"SPX": _linear_curve()},
             "days": {"SPX": 20}, "n_days": 20,
             "from": "2026-11-01", "to": "2026-11-27"}
    monkeypatch.setattr(uc, "_STATE", state)
    monkeypatch.setattr(uc, "_ensure", lambda: None)
    return state


@pytest.fixture
def no_curve(monkeypatch):
    monkeypatch.setattr(uc, "_STATE", {"mtime": 1, "curves": {}, "days": {},
                                       "n_days": 0, "from": "", "to": ""})
    monkeypatch.setattr(uc, "_ensure", lambda: None)


def test_cum_share_interpolates_within_minute(curve):
    assert uc.cum_share(0, "SPX") == 0.0
    assert uc.cum_share(195, "SPX") == pytest.approx(0.5)
    assert uc.cum_share(195.5, "SPX") == pytest.approx(0.5 + 1 / 390 * 0.5)
    # 收盘后按 1.0 处理, 不能超出曲线长度
    assert uc.cum_share(390, "SPX") == 1.0
    assert uc.cum_share(999, "SPX") == 1.0


def test_cum_share_falls_back_to_spx_for_unknown_code(curve):
    """曲线形状在三大指数间高度一致, 缺某一条时用 SPX 兜底比给 None 更有用。"""
    curve["curves"]["NDX"] = _linear_curve()
    assert uc.cum_share(195, "IWM") == pytest.approx(uc.cum_share(195, "SPX"))


def test_pace_is_none_without_curve(no_curve):
    """没有曲线就返回 None —— 绝不能拿 seq/390 当分母偷偷折算。"""
    r = uc.pace(0.30, 50.0, "SPX")
    assert r == {"pace": None, "share": None, "reliable": False, "reason": "no_curve"}
    assert uc.available() is False


def test_pace_guards_opening_minutes(curve):
    """seq<1.5 那根含开盘集合竞价, 单 tick 误差会被放大, 不给节奏。"""
    assert uc.pace(0.20, 1.0, "SPX")["reason"] == "too_early"
    assert uc.pace(0.20, 1.0, "SPX")["pace"] is None
    # 过了 1.5 分钟就正常折算
    r = uc.pace(0.20, 50.0, "SPX")
    assert r["reliable"] is True
    assert r["pace"] == pytest.approx(0.20 / (50 / 390), abs=0.01)


def test_available_requires_min_days(curve):
    """门槛 2 天: 1 天只是单条曲线(等于自身), 2 天起才谈得上「中位」。"""
    uc._STATE["days"] = {"SPX": 1}
    assert uc.available() is False
    uc._STATE["days"] = {"SPX": 2}
    assert uc.available() is True
    assert uc.curve_meta()["min_days"] == 2


def test_seq_now_matches_session_minutes():
    """seq 口径必须与 `volume_stats.session_pct` 一致: 09:30=0, 16:00=390。"""
    assert uc.seq_now(datetime(2026, 12, 4, 9, 30)) == 0.0
    assert uc.seq_now(datetime(2026, 12, 4, 10, 20)) == pytest.approx(50.0)
    assert uc.seq_now(datetime(2026, 12, 4, 16, 0)) == 390.0
    assert uc.seq_now(datetime(2026, 12, 4, 4, 0)) == 0.0     # 盘前夹到 0
    assert uc.seq_now(datetime(2026, 12, 4, 20, 0)) == 390.0  # 盘后夹到 390


def test_linear_extrapolation_overstates_opening_burst(curve):
    """核心论据: 开盘 30 分钟按线性折算会高估, 曲线口径才与「累计÷中位量」可比。

    2026-12-04 10:14 ET 实测: 标普累计 18.4% / 时间 11.3% -> 线性 1.63x。
    真实开盘集中度下 (首根 25%) 同一时刻的节奏应明显低于 1.63x。
    """
    seq = 44.0
    cum_ratio = 0.184
    linear = cum_ratio / (seq / 390)
    assert linear == pytest.approx(1.63, abs=0.01)
    # 用一条「首根吃掉 25%」的实测形状替换线性曲线
    front_loaded = _front_loaded(0.25)
    uc._STATE["curves"] = {"SPX": front_loaded}
    curve_pace = uc.pace(cum_ratio, seq, "SPX")["pace"]
    assert curve_pace < linear * 0.75


def _front_loaded(first: float) -> tuple[float, ...]:
    """首根占 first, 其余按指数衰减铺满全天, 末端归一到 1.0。"""
    inc = [0.0, first]
    for i in range(2, 391):
        inc.append((1 - first) * (0.055 * 2.718281828 ** (-i / 50) + 0.0016))
    total = sum(inc)
    out, run = [], 0.0
    for v in inc:
        run += v
        out.append(run / total)
    return tuple(out)
