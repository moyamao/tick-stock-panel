"""多市场情绪快照 API — 首页「多市场情绪条」的数据源。

读 `market_emotion` 落盘的三市场最新快照 (A股/港股/美股 分数、日变化、基准)。
港股/美股快照过期且处于交易时段时, 后台异步补抓一次 (HTTP 立即返回旧快照,
下一次轮询拿到新值): 首页打开即顺带把港美情绪攒进历史, 不必等用户点开对应页面。
A 股快照由看板总览请求自己写入, 这里不重复构建。
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime

from fastapi import APIRouter

from app.services import market_emotion

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/market-emotion", tags=["market-emotion"])

_REFRESH_MIN_INTERVAL = 120.0   # 同一市场后台刷新最短间隔
_FRESH_SECONDS = 180.0          # 快照比这更新鲜就不刷
_LOCK = threading.Lock()
_INFLIGHT: dict[str, bool] = {}
_LAST_TRIGGER: dict[str, float] = {}


def _market_active(market: str) -> bool:
    """只在交易时段后台补刷: 休市时快照不会变, 不白扫全市场。"""
    try:
        if market == "hk":
            from app.services import hk_market

            return hk_market.market_state().get("state") in ("pre", "open", "break")
        if market == "us":
            from app.services import us_market

            return us_market.market_state().get("state") in ("pre", "open", "post")
    except Exception:  # noqa: BLE001 - 状态判定失败按不刷新处理
        return False
    return False


def _is_fresh(snap: dict | None, now: float) -> bool:
    if not snap:
        return False
    stamp = snap.get("updated_at")
    if not stamp:
        return False
    try:
        ts = datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return False
    return (now - ts) < _FRESH_SECONDS


def _refresh_worker(market: str) -> None:
    try:
        market_emotion.capture_market(market)
    finally:
        with _LOCK:
            _INFLIGHT[market] = False


def _maybe_refresh_async(market: str, snap: dict | None) -> None:
    if market == "cn":
        return
    now = time.time()
    # 从未落过快照 (如美股周末首次打开首页) 时不受交易时段限制, 补抓一次最近收盘;
    # 已有快照则只在交易时段刷新, 休市不白扫全市场。
    if _is_fresh(snap, now) or (snap is not None and not _market_active(market)):
        return
    with _LOCK:
        if _INFLIGHT.get(market):
            return
        if now - _LAST_TRIGGER.get(market, 0.0) < _REFRESH_MIN_INTERVAL:
            return
        _LAST_TRIGGER[market] = now
        _INFLIGHT[market] = True
    threading.Thread(
        target=_refresh_worker, args=(market,), name=f"emotion-refresh-{market}", daemon=True,
    ).start()


@router.get("/overview")
def emotion_overview() -> dict:
    """三市场最新情绪快照; 港美在交易时段且快照过期时后台异步补刷。"""
    body = market_emotion.overview()
    by_market = {m["market"]: m for m in body["markets"] if isinstance(m, dict)}
    for market in ("hk", "us"):
        _maybe_refresh_async(market, by_market.get(market))
    return body
