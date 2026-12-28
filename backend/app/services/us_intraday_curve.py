"""美股日内成交量累积占比曲线（运行时查表，支持热更新）。

配套：
- 采集 `tools/us_intraday_curve_sync.py` —— 每日收盘后存一条腾讯 usMinute 曲线
- 聚合 `tools/rebuild_us_intraday_curve.py` —— 取跨日中位数，生成 `_us_intraday_curve_data.py`

## 解决什么问题

`volume_stats` 的 `pace_ratio`（节奏倍数）原先是 `累计 ÷ 中位量 ÷ 时间进度`，
即把 390 分钟当成均匀分布。美股恰恰最不均匀：开盘第一分钟（含集合竞价与
market-on-open）就占全天 20~36%，实测 2026-12-04 10:14 ET 时

    标普累计占中位量 18.4% / 时间进度 11.3% -> 线性 pace 1.63x
    纳指 29.4% / 11.3% -> 2.72x      道指 35.2% / 11.3% -> 3.29x

三个指数同一天不可能分化到 2 倍，差异几乎全部来自「开盘集中度不同」。改用曲线后
分母换成「该时点的历史典型累计占比」，同一时刻的横向比较才有意义。

## 为什么带热更新

曲线由 `rebuild_us_intraday_curve.py` 每天重写 `_us_intraday_curve_data.py`，
而后端是常驻进程、模块只在 import 时读一次。若不检查文件 mtime，新曲线要等到
下次重启才生效 —— 等于「建好了却一直不用」。这里每次访问先 stat 一次（微秒级），
变了就 reload，失败则继续用旧曲线。
"""
from __future__ import annotations

import importlib
from datetime import datetime
from pathlib import Path

from app.services import _us_intraday_curve_data as _data

SESSION_MINUTES = 390
# 半日市 (感恩节次日/平安夜/7月3日) 提前到 13:00 ET 收盘 = 开盘后 210 分钟
HALF_DAY_MINUTES = 210
N_POINTS = SESSION_MINUTES + 1

# 开盘头两分钟内曲线还没「站稳」(seq=1 那根含集合竞价, 单个 tick 的误差会被放大)
MIN_SEQ = 1.5
# 典型累计占比低于此值时不折算（约等于开盘不足一分钟）
MIN_SHARE = 0.03
# 样本天数门槛：2 天即可启用（两日取中位 = 两日均值, 抗噪弱于 3 日, 但能把启用提前
# 一个交易日）。已知代价: 若其中一天是异常放量/缩量日, 整条曲线形状会被带偏约 5~10%。
MIN_DAYS = 2

_FALLBACK = "SPX"
_DATA_PATH = Path(_data.__file__)

_STATE: dict = {
    "mtime": None,
    "curves": {},
    "days": {},
    "n_days": 0,
    "window_days": 0,
    "from": "",
    "to": "",
}


def _ensure() -> None:
    """数据文件变了就 reload（同一进程内只做一次 stat）。"""
    try:
        mtime = _DATA_PATH.stat().st_mtime
    except OSError:
        return
    if _STATE["mtime"] == mtime:
        return
    try:
        mod = importlib.reload(_data)
    except Exception:  # noqa: BLE001 - 文件正在被重写时可能读到半截, 保持旧曲线
        return
    _STATE.update(
        mtime=mtime,
        curves=getattr(mod, "CURVES", {}) or {},
        days=getattr(mod, "CURVE_DAYS", {}) or {},
        n_days=getattr(mod, "N_DAYS", 0) or 0,
        window_days=getattr(mod, "WINDOW_DAYS", 0) or 0,
        **{"from": getattr(mod, "BUILT_FROM", ""),
           "to": getattr(mod, "BUILT_TO", "")},
    )


def available() -> bool:
    """曲线是否已建成（样本天数达标且至少有一条曲线）。"""
    _ensure()
    return bool(_STATE["curves"]) and max(_STATE["days"].values() or [0]) >= MIN_DAYS


def seq_now(now: datetime | None = None) -> float:
    """当前时刻对应的交易分钟序号（连续值, 0~390）。

    与 `volume_stats` 里 `pct` 的口径一致: 09:30 为 0, 16:00 为 390。
    传入的 `now` 必须是美东时间。
    """
    if now is None:
        now = datetime.now()
    elapsed = (now.hour * 60 + now.minute) - (9 * 60 + 30) + now.second / 60.0
    return max(0.0, min(float(SESSION_MINUTES), elapsed))


def cum_share(seq: float, code: str | None = None) -> float | None:
    """seq 时点的历史典型累计成交量占比（0~1）。无曲线时返回 None。

    线性插值; seq<=0 返回 0, seq>=390 返回 1.0。
    """
    _ensure()
    curves = _STATE["curves"]
    curve = curves.get(code or _FALLBACK) or curves.get(_FALLBACK)
    if not curve:
        return None
    if seq <= 0:
        return 0.0
    if seq >= SESSION_MINUTES:
        return 1.0
    lo = min(int(seq), len(curve) - 1)
    hi = min(lo + 1, len(curve) - 1)
    frac = seq - int(seq)
    if frac <= 0 or hi == lo:
        return curve[lo]
    return curve[lo] + (curve[hi] - curve[lo]) * frac


def pace(cum_ratio: float, seq: float, code: str | None = None) -> dict:
    """把「累计 ÷ 全天中位量」还原成「按当前节奏走完全天」的倍数。

    Returns:
        {"pace": float|None, "share": float|None, "reliable": bool, "reason": str}
        - pace: 节奏倍数; None 表示不给（曲线缺失或太早）
        - share: 用到的典型累计占比
    """
    share = cum_share(seq, code)
    if share is None:
        return {"pace": None, "share": None, "reliable": False, "reason": "no_curve"}
    if seq < MIN_SEQ:
        return {"pace": None, "share": share, "reliable": False, "reason": "too_early"}
    if share < MIN_SHARE:
        return {"pace": None, "share": share, "reliable": False, "reason": "low_share"}
    return {"pace": round(cum_ratio / share, 3), "share": share,
            "reliable": True, "reason": "ok"}


def curve_meta() -> dict:
    """曲线出处，供接口/前端标口径。"""
    _ensure()
    return {
        "n_days": _STATE["n_days"],
        "window_days": _STATE.get("window_days", 0),
        "min_days": MIN_DAYS,
        "window_start": _STATE["from"],
        "window_end": _STATE["to"],
        "points": N_POINTS,
        "days_by_index": dict(_STATE["days"]),
        "available": available(),
    }


if __name__ == "__main__":  # pragma: no cover - 人工自检
    meta = curve_meta()
    print(f"可用 {meta['available']} | {meta['n_days']} 日 {meta['window_start']}~{meta['window_end']}")
    for code in sorted(_STATE["curves"]):
        c = _STATE["curves"][code]
        marks = [1, 5, 15, 30, 60, 120, 240, 390]
        print(f"  {code:5} " + "  ".join(f"{m:3d}m={c[m] * 100:5.1f}%" for m in marks))
    print("\n示例: 累计为中位量 30%, 10:20 (seq=50) 时")
    for code in sorted(_STATE["curves"]) or ["SPX"]:
        r = pace(0.30, 50.0, code)
        share = "-" if r["share"] is None else f"{r['share'] * 100:.1f}%"
        print(f"  {code}: share={share}, pace={r['pace']} (线性 {0.30 / (50 / 390):.2f}x)")
