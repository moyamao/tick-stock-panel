"""港股看盘 API — 只读外部行情, 不写 data/ 任何分区。

与美股接口 (/api/us) 完全同构, 前端看盘页共用同一套版式与组件。
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException, Query

from app.services import hk_fast_rise, hk_market

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/hk", tags=["hk"])


@router.get("/overview")
def hk_overview() -> dict:
    """指数、涨跌分布、情绪雷达、量能、背离、VHSI、52周位置、四大榜单。"""
    try:
        return hk_market.overview()
    except hk_market.HkMarketError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/kline")
def hk_kline(
    symbol: str = Query(..., min_length=1, max_length=16),
    days: int = Query(180, ge=20, le=1000),
) -> dict:
    try:
        return hk_market.daily(symbol, days)
    except hk_market.HkMarketError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/intraday")
def hk_intraday(symbol: str = Query(..., min_length=1, max_length=16)) -> dict:
    """当日分时 (港股 09:30-12:00 + 13:00-16:00, 330 分钟), 盘中缓存 3s。"""
    try:
        return hk_market.intraday(symbol)
    except hk_market.HkMarketError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/quote")
def hk_quote(symbols: str = Query(..., min_length=1, max_length=512)) -> dict:
    codes = [part.strip() for part in symbols.split(",") if part.strip()]
    if not codes:
        raise HTTPException(status_code=400, detail="symbols 为空")
    if len(codes) > 50:
        raise HTTPException(status_code=400, detail="symbols 最多 50 个")
    try:
        return {"rows": hk_market.quotes(codes)}
    except hk_market.HkMarketError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/tick")
def hk_tick(symbols: str = Query(..., min_length=1, max_length=512)) -> dict:
    """腾讯港股逐笔报价 (带报价时间戳), 给盘中高频刷新单只标的用。"""
    codes = [part.strip() for part in symbols.split(",") if part.strip()]
    if not codes:
        raise HTTPException(status_code=400, detail="symbols 为空")
    if len(codes) > 20:
        raise HTTPException(status_code=400, detail="symbols 最多 20 个")
    rows = []
    for code in codes:
        try:
            row = hk_market.tencent_quote(code)
        except hk_market.HkMarketError as exc:
            logger.info("hk tick %s failed: %s", code, exc)
            row = None
        if row:
            rows.append(row)
    if not rows:
        raise HTTPException(status_code=503, detail="实时报价不可用")
    return {"rows": rows, "as_of": hk_market.market_state()}


@router.get("/fast_rise")
def hk_fast_rise_view() -> dict:
    """港股速涨监控: 最近 1 分钟急拉 >=2% 的个股 (全市场口径, 后台每 8 秒采样)。"""
    return hk_fast_rise.status()
