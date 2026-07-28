import React from 'react'
import type { LucideIcon } from 'lucide-react'

interface StatCardProps {
  label: string
  value: string | number
  icon: LucideIcon
  color?: 'indigo' | 'blue' | 'emerald' | 'amber' | 'red' | 'violet'
  sub?: string
}

const colorMap: Record<NonNullable<StatCardProps['color']>, { bg: string; icon: string; value: string }> = {
  indigo:  { bg: 'bg-brand-50',   icon: 'text-brand-600',  value: 'text-brand-700'  },
  blue:    { bg: 'bg-blue-50',    icon: 'text-blue-600',   value: 'text-blue-700'   },
  emerald: { bg: 'bg-emerald-50', icon: 'text-emerald-600',value: 'text-emerald-700'},
  amber:   { bg: 'bg-amber-50',   icon: 'text-amber-500',  value: 'text-amber-700'  },
  red:     { bg: 'bg-red-50',     icon: 'text-red-500',    value: 'text-red-700'    },
  violet:  { bg: 'bg-violet-50',  icon: 'text-violet-600', value: 'text-violet-700' },
}

export default function StatCard({ label, value, icon: Icon, color = 'indigo', sub }: StatCardProps) {
  const c = colorMap[color]
  return (
    <div className="bg-white rounded-xl border border-slate-100 shadow-sm p-5 flex items-start gap-4">
      <div className={`${c.bg} rounded-xl p-3 shrink-0`}>
        <Icon size={22} className={c.icon} />
      </div>
      <div className="min-w-0">
        <p className="text-xs font-medium text-slate-500 uppercase tracking-wide">{label}</p>
        <p className={`text-2xl font-bold mt-0.5 ${c.value} tabular-nums`}>{value.toLocaleString()}</p>
        {sub && <p className="text-xs text-slate-400 mt-0.5">{sub}</p>}
      </div>
    </div>
  )
}
