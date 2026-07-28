import React from 'react'

const MAP: Record<string, { label: string; classes: string }> = {
  active:   { label: 'Ativo',    classes: 'bg-emerald-100 text-emerald-700 ring-1 ring-emerald-200' },
  unusable: { label: 'Inútil',   classes: 'bg-red-100 text-red-700 ring-1 ring-red-200'             },
  review:   { label: 'Revisão',  classes: 'bg-amber-100 text-amber-700 ring-1 ring-amber-200'       },
  new:      { label: 'Novo',     classes: 'bg-brand-100 text-brand-700 ring-1 ring-brand-200'       },
  running:  { label: 'Rodando',  classes: 'bg-blue-100 text-blue-700 ring-1 ring-blue-200'          },
  idle:     { label: 'Ocioso',   classes: 'bg-slate-100 text-slate-600 ring-1 ring-slate-200'       },
  error:    { label: 'Erro',     classes: 'bg-red-100 text-red-700 ring-1 ring-red-200'             },
}

interface Props {
  status: string
  className?: string
}

export default function StatusBadge({ status, className = '' }: Props) {
  const key = status?.toLowerCase() ?? ''
  const s = MAP[key] ?? { label: status ?? '—', classes: 'bg-slate-100 text-slate-600' }
  return (
    <span className={`inline-flex items-center px-2 py-0.5 rounded-full text-xs font-semibold ${s.classes} ${className}`}>
      {s.label}
    </span>
  )
}
