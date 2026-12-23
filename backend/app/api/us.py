"""美股看盘 API — 只读外部行情, 不写 data/ 任何分区。

与 A 股接口完全隔离: 没有分区仓库、enriched 管线、涨跌停/竞价口径,
整块下线只需删本文件、us_market.py 和 main.py 里的一行 include_router。
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException, Query

from app.services import us_fast_rise, us_market

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/us", tags=["us"])


@router.get("/overview")
def us_overview() -> dict:
    """指数、涨跌家数、四大榜单。单区块失败会在 errors 里给出, 不整体 500。"""
    try:
        return us_market.overview()
    except us_market.UsMarketError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/kline")
def us_kline(
    symbol: str = Query(..., min_length=1, max_length=16),
    days: int = Query(180, ge=20, le=1000),
) -> dict:
    try:
        return us_market.daily(symbol, days)
    except us_market.UsMarketError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/intraday")
def us_intraday(symbol: str = Query(..., min_length=1, max_length=16)) -> dict:
    """当日分时 (美东 09:30-16:00, 390 分钟), 盘中缓存 3s。"""
    try:
        return us_market.intraday(symbol)
    except us_market.UsMarketError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/quote")
def us_quote(symbols: str = Query(..., min_length=1, max_length=512)) -> dict:
    """逗号分隔的批量报价, 单次建议不超过 50 个代码。"""
    codes = [part.strip() for part in symbols.split(",") if part.strip()]
    if not codes:
        raise HTTPException(status_code=400, detail="symbols 为空")
    if len(codes) > 50:
        raise HTTPException(status_code=400, detail="symbols 最多 50 个")
    try:
        return {"rows": us_market.quotes(codes)}
    except us_market.UsMarketError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/tick")
def us_tick(symbols: str = Query(..., min_length=1, max_length=512)) -> dict:
    """腾讯逐笔报价 (带报价时间戳), 给盘中高频刷新单只标的用。"""
    codes = [part.strip() for part in symbols.split(",") if part.strip()]
    if not codes:
        raise HTTPException(status_code=400, detail="symbols 为空")
    if len(codes) > 20:
        raise HTTPException(status_code=400, detail="symbols 最多 20 个")
    rows = []
    for code in codes:
        try:
            row = us_market.tencent_quote(code)
        except us_market.UsMarketError as exc:
            logger.info("us tick %s failed: %s", code, exc)
            row = None
        if row:
            rows.append(row)
    if not rows:
        raise HTTPException(status_code=503, detail="实时报价不可用")
    return {"rows": rows, "as_of": us_market.market_state()}



@router.get("/rank")
def us_rank(limit: int = Query(100, ge=1, le=500)) -> dict:
    """全市场当日成交额前 N 名（交易闸门：成交额全市场 Top100）。"""
    try:
        return us_market.top_by_amount(limit)
    except us_market.UsMarketError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/fast_rise")
def us_fast_rise_view() -> dict:
    """美股速涨监控: 最近 1 分钟急拉 >=2% 的个股 (全市场口径, 后台每 8 秒采样)。"""
    return us_fast_rise.status()
