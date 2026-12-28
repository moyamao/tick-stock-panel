import { Link } from 'react-router-dom'
import type { MarketEmotionSnapshot } from '@/lib/api'
import { scoreColor } from '@/components/dashboard/shared'

type CnFallback = {
  score: number
  label: string
  data_date?: string | null
  basis?: string
  history_days?: number
  min_history?: number
  delta?: number | null
}

const ROUTES: Record<string, string> = { cn: '/', hk: '/hk', us: '/us' }
const ORDER = ['cn', 'hk', 'us'] as const

/** 首页「多市场情绪条」: A股/港股/美股同一套六维骨架与分位计分, 分数可横比。
 *  港股/美股快照由后端落盘 (收盘后定时 + 交易时段首次打开首页时后台补刷),
 *  A 股直接用当前看板这帧 emotion 兜底, 避免多市场接口比看板慢半拍出现空位。 */
export function MultiMarketEmotionBar({
  snapshots, cn, loading,
}: {
  snapshots?: MarketEmotionSnapshot[]
  cn?: CnFallback | null
  loading?: boolean
}) {
  const byMarket = new Map((snapshots ?? []).map(s => [s.market, s]))
  const rows: {
    market: string; label: string; score: number; scoreLabel: string; date: string
    delta: number | null; basis: string; historyDays: number; minHistory: number
  }[] = ORDER.map(m => {
    const s = byMarket.get(m)
    if (m === 'cn' && cn && (!s || (cn.data_date ?? '') >= s.date)) {
      return {
        market: m, label: 'A股', score: cn.score, scoreLabel: cn.label,
        date: cn.data_date ?? s?.date ?? '', delta: cn.delta ?? null,
        basis: cn.basis ?? s?.basis ?? 'range', historyDays: cn.history_days ?? 0,
        minHistory: cn.min_history ?? s?.min_history ?? 60,
      }
    }
    if (!s) return null
    return {
      market: m, label: s.market_label, score: s.score, scoreLabel: s.score_label,
      date: s.date, delta: s.delta, basis: s.basis,
      historyDays: s.history_days, minHistory: s.min_history,
    }
  }).filter((r): r is NonNullable<typeof r> => r !== null)

  if (!rows.length) {
    if (!loading) return null
    return (
      <div className="mb-1.5 flex items-center gap-2 rounded-card border border-border bg-surface/80 px-3 py-1.5 text-[11px] text-muted">
        多市场情绪加载中…
      </div>
    )
  }

  return (
    <div
      className="mb-1.5 flex flex-wrap items-center gap-x-3 gap-y-1 rounded-card border border-border bg-surface/80 px-3 py-1.5"
      title="三市场共用同一套六维骨架(指数/广度/量能/风险偏好/抗跌/动量)与等权规则; 历史满 60 交易日后按各自近一年分位计分, 分数越极端越可横比。"
    >
      <span className="text-[11px] font-semibold text-secondary">多市场情绪</span>
      {rows.map(r => {
        const color = scoreColor(r.score)
        const delta = r.delta
        return (
          <Link
            key={r.market}
            to={ROUTES[r.market] ?? '/'}
            className="group flex items-center gap-1.5 rounded-md border px-2 py-0.5 text-[11px] transition-colors hover:bg-elevated"
            style={{ borderColor: `${color}40`, background: `${color}10` }}
          >
            <span className="text-secondary group-hover:text-foreground">{r.label}</span>
            <span className="font-mono text-[13px] font-bold" style={{ color }}>{r.score}</span>
            <span className="text-secondary">{r.scoreLabel}</span>
            {delta != null && delta !== 0 && (
              <span className="font-mono text-[10px]" style={{ color: delta > 0 ? '#F04438' : '#12B76A' }}>
                {delta > 0 ? '+' : ''}{delta}
              </span>
            )}
            <span
              className="rounded bg-elevated px-1 py-px text-[9px] leading-none text-muted"
              title={r.basis === 'percentile'
                ? `自身近一年历史分位 (${r.historyDays} 个交易日) · 数据日 ${r.date}`
                : `冷启动期: 统一绝对区间 (历史 ${r.historyDays}/${r.minHistory} 日, 满 ${r.minHistory} 日切分位) · 数据日 ${r.date}`}
            >
              {r.basis === 'percentile' ? '分位' : '区间'}
            </span>
            <span className="font-mono text-[9px] text-muted">{r.date.slice(5)}</span>
          </Link>
        )
      })}
      <span className="ml-auto text-[10px] text-muted">统一六维口径 · 悬停看基准与数据日</span>
    </div>
  )
}
