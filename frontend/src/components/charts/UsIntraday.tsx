import { useMemo, useState } from 'react'
import type { HistogramData, LineData, Time } from 'lightweight-charts'
import type { HkIntraday, UsIntraday as UsIntradayData } from '@/lib/api'
import { CHART_COLORS as C, minuteTime, timeKey, type PlotSeries } from '@/lib/lightweight-model'
import { plotPaneHeights } from '@/lib/chart-layout'
import { fmtBigNum, fmtPct } from '@/lib/format'
import { fmtPrice, pctClass } from '@/components/dashboard/shared'
import { FinancialPlot } from './FinancialPlot'
import type { AnnotationData } from './ChartAnnotations'

export type IntradaySession = 'us' | 'hk'

/** 连续交易时段的分钟轴:
 *  美股 09:30-15:59 共 390 根 (不含 16:00 收盘竞价);
 *  港股 09:30-11:59 + 13:00-15:59 共 330 根 (12:00-13:00 午间休市不占横轴)。 */
function sessionMinutes(session: IntradaySession): string[] {
  const ranges: [number, number][] = session === 'hk'
    ? [[9 * 60 + 30, 150], [13 * 60, 180]]
    : [[9 * 60 + 30, 390]]
  const out: string[] = []
  for (const [start, count] of ranges) {
    for (let i = 0; i < count; i += 1) {
      const m = start + i
      out.push(`${String(Math.floor(m / 60)).padStart(2, '0')}:${String(m % 60).padStart(2, '0')}`)
    }
  }
  return out
}

const SESSIONS: Record<IntradaySession, string[]> = {
  us: sessionMinutes('us'),
  hk: sessionMinutes('hk'),
}

const SESSION_META: Record<IntradaySession, { label: string; total: number; currency: string; range: string }> = {
  us: { label: '美东', total: 390, currency: '$', range: '09:30-16:00' },
  hk: { label: '香港', total: 330, currency: 'HK$', range: '09:30-12:00 / 13:00-16:00' },
}

export interface UsIntradayProps {
  data: UsIntradayData | HkIntraday
  height?: number
  /** 交易时段口径, 默认美股; 港股传 'hk' (330 分钟 + 午休 + 港元) */
  session?: IntradaySession
}

/**
 * 美股分时图。
 *
 * 没有复用 LightweightIntraday: 那个组件按 A 股 241 个交易分钟白名单过滤数据
 * (09:30-11:30 / 13:00-15:00), 美股 12:00-16:00 会被整体丢弃。这里直接拼
 * 09:30-15:59 的完整时间轴, 尚未发生的分钟用隐藏的 timeline 撑开横轴,
 * 这样盘中图形不会因为只有几十根就被拉伸变形。
 */
export function UsIntradayChart({ data, height = 430, session = 'us' }: UsIntradayProps) {
  const [hover, setHover] = useState<string | null>(null)
  const meta = SESSION_META[session]
  const sessionAxis = SESSIONS[session]

  const model = useMemo(() => {
    const prev = data.prev_close ?? data.bars[0]?.price ?? 0
    const color = data.price >= prev ? C.up : C.down
    const price: LineData<Time>[] = []
    const avg: LineData<Time>[] = []
    const volume: HistogramData<Time>[] = []
    const points = new Map<string, UsIntradayData['bars'][number]>()
    let last = prev
    data.bars.forEach(bar => {
      const time = minuteTime(`${data.date} ${bar.time}`)
      price.push({ time, value: bar.price })
      avg.push({ time, value: bar.avg })
      volume.push({
        time,
        value: bar.volume,
        color: bar.price === last ? 'rgba(161,161,170,0.45)' : bar.price > last ? 'rgba(199,64,64,0.55)' : 'rgba(45,155,101,0.55)',
      })
      last = bar.price
      points.set(timeKey(time), bar)
    })
    // 隐藏序列撑满整个交易时段, 保证未走完的部分留白而不是被拉伸
    const timeline: LineData<Time>[] = sessionAxis.map(m => ({ time: minuteTime(`${data.date} ${m}`), value: prev }))
    const prefix = session === 'hk' ? 'hk' : 'us'
    const series: PlotSeries[] = [
      { id: `${prefix}-timeline`, type: 'Line', pane: 0, data: timeline, visible: false },
      { id: `${prefix}-price`, type: 'Baseline', pane: 0, data: price, color, baseValue: prev, lineWidth: 2 },
      { id: `${prefix}-avg`, type: 'Line', pane: 0, data: avg, color: C.average, lineWidth: 1 },
      { id: `${prefix}-volume`, type: 'Histogram', pane: 1, data: volume, priceFormat: 'volume' },
    ]
    return { prev, color, series, points }
  }, [data, session, sessionAxis])

  const point = (hover && model.points.get(hover)) || data.bars[data.bars.length - 1]
  const change = model.prev ? point.price / model.prev - 1 : null
  const annotations = useMemo<AnnotationData>(() => ({
    dates: [data.date],
    priceLines: model.prev ? [{ value: model.prev, color: '#A1A1AA', opacity: 0.75 }] : [],
    precision: 2,
  }), [data.date, model.prev])

  return (
    <div className="w-full min-w-0">
      <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 border-b border-border/50 bg-elevated/20 px-3 py-1.5 text-[11px]">
        <span className="font-mono text-sm font-semibold text-primary">{data.symbol}</span>
        <span className="text-secondary">{data.name || '—'}</span>
        <span className={`font-mono text-sm font-semibold ${pctClass(change == null ? null : change * 100)}`}>
          {fmtPrice(point.price)}
        </span>
        <span className={`font-mono text-xs ${pctClass(change == null ? null : change * 100)}`}>{fmtPct(change)}</span>
        <span className="text-muted">均价 <span className="font-mono text-secondary">{fmtPrice(point.avg)}</span></span>
        <span className="text-muted">量 <span className="font-mono text-secondary">{fmtBigNum(point.cum_volume)}</span></span>
        <span className="text-muted">额 <span className="font-mono text-secondary">{meta.currency}{fmtBigNum(point.cum_amount)}</span></span>
        <span className="ml-auto font-mono text-[10px] text-muted">
          {hover ? point.time : data.quote_time || point.time} {meta.label}
        </span>
      </div>
      <div className="flex flex-wrap gap-x-4 px-3 py-1 font-mono text-[10px] text-muted">
        <span>开 <span className="text-secondary">{fmtPrice(data.open)}</span></span>
        <span>高 <span className="text-secondary">{fmtPrice(data.high)}</span></span>
        <span>低 <span className="text-secondary">{fmtPrice(data.low)}</span></span>
        <span>昨收 <span className="text-secondary">{fmtPrice(model.prev)}</span></span>
        <span className="ml-auto">{data.total_minutes} / {meta.total} 分钟</span>
      </div>
      <FinancialPlot
        scope={`${session}:${data.symbol}:${data.date}`}
        series={model.series}
        height={Math.max(260, height - 56)}
        paneHeights={plotPaneHeights(Math.max(260, height - 56), 1)}
        intraday
        visibleBars="all"
        annotations={annotations}
        pricePrecision={2}
        currentPrice={point.price}
        onHover={time => setHover(time)}
      />
    </div>
  )
}
