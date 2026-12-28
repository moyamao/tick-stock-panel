import { Sparkles } from 'lucide-react'
import type { MarketEmotion } from '@/lib/api'
import { EmotionRadar } from '@/components/dashboard/widgets'
import { scoreColor, SectionTitle } from '@/components/dashboard/shared'

/** 基准说明: 三市场同一套六维骨架, 历史满 min_history 交易日后切「自身历史分位」,
 *  冷启动期退回统一绝对区间 —— 分数含义随基准变化, 卡片底部必须写清楚。 */
export function emotionBasisText(
  e: Pick<MarketEmotion, 'basis' | 'history_days' | 'min_history' | 'data_date'> | null | undefined,
): string {
  if (!e) return ''
  const hist = e.history_days ?? 0
  const min = e.min_history ?? 60
  const date = e.data_date ? ` · ${e.data_date}` : ''
  if (e.basis === 'percentile') return `基准: 自身近一年分位 (${hist}日)${date}`
  return `基准: 统一绝对区间 (历史 ${hist}/${min}日, 满 ${min} 日切分位)${date}`
}

/** 情绪雷达卡片 (A股/港股/美股共用) — 分数与六维明细全部由后端 market_emotion 算好。
 *  前端不再本地算分, 避免口径漂移与重复扣分; hover 顶点看每个子项的实际值与得分。 */
export function SentimentRadarCard({ emotion, className }: {
  emotion?: MarketEmotion | null
  className?: string
}) {
  if (!emotion || !emotion.radar?.length) {
    return (
      <section className={`flex items-center justify-center rounded-card border border-border bg-surface/80 px-4 py-6 text-xs text-muted ${className ?? ''}`}>
        情绪雷达待算：数据到位后自动出现
      </section>
    )
  }
  const color = scoreColor(emotion.score)
  const delta = emotion.delta
  const deltaText = delta == null || delta === 0 ? '' : ` · 较上日 ${delta > 0 ? '+' : ''}${delta}`
  const basis = emotionBasisText(emotion)
  return (
    <section
      className={`flex h-full flex-col overflow-hidden rounded-card border border-border bg-surface/80 p-1.5 ${className ?? ''}`}
      style={{ borderColor: `${color}40` }}
    >
      <SectionTitle
        icon={Sparkles}
        title="情绪雷达"
        hint={`情绪评分 ${emotion.score} · ${emotion.label}${deltaText}`}
      />
      <div className="flex flex-1 items-center justify-center">
        {/* w-full 包裹: 组件根节点宽度是 auto, 直接当 flex item 会让 svg 的 w-full 失去参照而塌缩 */}
        <div className="w-full">
          <EmotionRadar
            radar={emotion.radar}
            score={emotion.score}
            detail={emotion.dimensions}
          />
        </div>
      </div>
      <div className="truncate px-1 pb-0.5 text-center text-[10px] text-muted" title={basis}>
        {basis}
      </div>
    </section>
  )
}
