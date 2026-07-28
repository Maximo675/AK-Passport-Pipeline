import React, { useEffect, useState } from 'react'
import {
  BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer,
  PieChart, Pie, Cell, Legend,
} from 'recharts'
import {
  FileStack, Globe, CalendarX, XCircle, Sparkles,
} from 'lucide-react'
import PageHeader from '../components/PageHeader'
import StatCard   from '../components/StatCard'
import { fetchStats } from '../api'
import type { DashboardStats } from '../types'

const PIE_COLORS = ['#6366f1', '#ef4444', '#f59e0b', '#10b981']

export default function Overview() {
  const [stats, setStats]   = useState<DashboardStats | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError]   = useState<string | null>(null)

  useEffect(() => {
    setLoading(true)
    fetchStats()
      .then(setStats)
      .catch(e => setError(String(e)))
      .finally(() => setLoading(false))
  }, [])

  if (loading) return <Spinner />
  if (error)   return <ErrorMsg msg={error} />
  if (!stats)  return null

  const pieData = Object.entries(stats.por_status).map(([name, value]) => ({ name, value }))
  const top20   = stats.top_paises.slice(0, 20)

  return (
    <div className="p-8 space-y-8">
      <PageHeader
        title="Overview"
        subtitle="Visão geral do banco de dados de passaportes"
      />

      {/* Stat cards */}
      <div className="grid grid-cols-2 xl:grid-cols-5 gap-4">
        <StatCard label="Total documentos" value={stats.total}      icon={FileStack}  color="indigo"  />
        <StatCard label="Países"           value={stats.paises}     icon={Globe}      color="blue"    />
        <StatCard label="Sem data"         value={stats.sem_data}   icon={CalendarX}  color="amber"   />
        <StatCard label="Inúteis"          value={stats.inuteis}    icon={XCircle}    color="red"     />
        <StatCard label="Modelos novos"    value={stats.docs_novos} icon={Sparkles}   color="violet"  />
      </div>

      {/* Charts row */}
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-6">
        {/* Top countries bar chart */}
        <div className="xl:col-span-2 bg-white rounded-xl border border-slate-100 shadow-sm p-6">
          <h2 className="text-sm font-semibold text-slate-700 mb-5">Top países — documentos</h2>
          <ResponsiveContainer width="100%" height={280}>
            <BarChart data={top20} margin={{ top: 0, right: 0, left: -20, bottom: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#f1f5f9" />
              <XAxis
                dataKey="country"
                tick={{ fontSize: 11, fill: '#64748b' }}
                tickLine={false}
                axisLine={{ stroke: '#e2e8f0' }}
              />
              <YAxis
                tick={{ fontSize: 11, fill: '#64748b' }}
                tickLine={false}
                axisLine={false}
              />
              <Tooltip
                contentStyle={{ borderRadius: '8px', border: '1px solid #e2e8f0', fontSize: 12 }}
                cursor={{ fill: '#f8fafc' }}
              />
              <Bar dataKey="total" fill="#6366f1" radius={[4, 4, 0, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </div>

        {/* Status pie */}
        <div className="bg-white rounded-xl border border-slate-100 shadow-sm p-6">
          <h2 className="text-sm font-semibold text-slate-700 mb-5">Distribuição por status</h2>
          <ResponsiveContainer width="100%" height={280}>
            <PieChart>
              <Pie
                data={pieData}
                cx="50%"
                cy="45%"
                innerRadius={70}
                outerRadius={100}
                paddingAngle={4}
                dataKey="value"
              >
                {pieData.map((_, i) => (
                  <Cell key={i} fill={PIE_COLORS[i % PIE_COLORS.length]} />
                ))}
              </Pie>
              <Legend
                iconType="circle"
                iconSize={8}
                formatter={(v) => <span className="text-xs text-slate-600">{v}</span>}
              />
              <Tooltip
                contentStyle={{ borderRadius: '8px', border: '1px solid #e2e8f0', fontSize: 12 }}
              />
            </PieChart>
          </ResponsiveContainer>
        </div>
      </div>
    </div>
  )
}

function Spinner() {
  return (
    <div className="flex items-center justify-center h-full">
      <div className="w-8 h-8 border-4 border-brand-200 border-t-brand-600 rounded-full animate-spin" />
    </div>
  )
}

function ErrorMsg({ msg }: { msg: string }) {
  return (
    <div className="m-8 p-6 rounded-xl bg-red-50 border border-red-200 text-red-700 text-sm">
      <strong>Erro:</strong> {msg}
    </div>
  )
}
