import React, { useEffect, useState } from 'react'
import {
  BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, Legend,
} from 'recharts'
import PageHeader from '../components/PageHeader'
import { fetchErrorReport, fetchGalleryCountries } from '../api'
import type { ErrorRow } from '../types'

interface CountryStat {
  country: string
  ICAO: number
  NO_ICAO: number
  total: number
}

export default function Reports() {
  const [rows,      setRows]      = useState<ErrorRow[]>([])
  const [countries, setCountries] = useState<string[]>([])
  const [filter,    setFilter]    = useState('')
  const [loading,   setLoading]   = useState(true)
  const [error,     setError]     = useState<string | null>(null)

  useEffect(() => {
    fetchGalleryCountries().then(cs => setCountries(['', ...cs])).catch(() => {})
  }, [])

  useEffect(() => {
    setLoading(true)
    fetchErrorReport(filter || undefined)
      .then(setRows)
      .catch(e => setError(String(e)))
      .finally(() => setLoading(false))
  }, [filter])

  // Aggregate by country for chart
  const byCountry: CountryStat[] = Object.values(
    rows.reduce<Record<string, CountryStat>>((acc, r) => {
      if (!acc[r.country]) acc[r.country] = { country: r.country, ICAO: 0, NO_ICAO: 0, total: 0 }
      acc[r.country][r.type as 'ICAO' | 'NO_ICAO'] += r.count
      acc[r.country].total += r.count
      return acc
    }, {})
  ).sort((a, b) => b.total - a.total).slice(0, 20)

  return (
    <div className="p-8 space-y-6">
      <PageHeader
        title="Relatório de Erros"
        subtitle="Erros ICAO e NO_ICAO por país"
      />

      {/* Filter */}
      <div className="px-8">
        <select
          value={filter}
          onChange={e => setFilter(e.target.value)}
          className="select-field"
        >
          <option value="">Todos os países</option>
          {countries.filter(Boolean).map(c => <option key={c} value={c}>{c}</option>)}
        </select>
      </div>

      {loading ? (
        <div className="flex items-center justify-center py-20">
          <div className="w-8 h-8 border-4 border-brand-200 border-t-brand-600 rounded-full animate-spin" />
        </div>
      ) : error ? (
        <div className="mx-8 p-4 rounded-lg bg-red-50 border border-red-200 text-red-700 text-sm">{error}</div>
      ) : (
        <>
          {/* Chart */}
          {byCountry.length > 0 && (
            <div className="mx-8 bg-white rounded-xl border border-slate-100 shadow-sm p-6">
              <h2 className="text-sm font-semibold text-slate-700 mb-5">Erros por país (top 20)</h2>
              <ResponsiveContainer width="100%" height={300}>
                <BarChart data={byCountry} margin={{ top: 0, right: 0, left: -20, bottom: 0 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#f1f5f9" />
                  <XAxis
                    dataKey="country"
                    tick={{ fontSize: 11, fill: '#64748b' }}
                    tickLine={false}
                    axisLine={{ stroke: '#e2e8f0' }}
                  />
                  <YAxis tick={{ fontSize: 11, fill: '#64748b' }} tickLine={false} axisLine={false} />
                  <Tooltip
                    contentStyle={{ borderRadius: '8px', border: '1px solid #e2e8f0', fontSize: 12 }}
                    cursor={{ fill: '#f8fafc' }}
                  />
                  <Legend iconType="circle" iconSize={8} />
                  <Bar dataKey="ICAO"    name="ICAO"    fill="#6366f1" radius={[3, 3, 0, 0]} stackId="a" />
                  <Bar dataKey="NO_ICAO" name="NO_ICAO" fill="#f59e0b" radius={[3, 3, 0, 0]} stackId="a" />
                </BarChart>
              </ResponsiveContainer>
            </div>
          )}

          {/* Table */}
          <div className="mx-8 bg-white rounded-xl border border-slate-100 shadow-sm overflow-hidden">
            <div className="px-6 py-4 border-b border-slate-100">
              <span className="text-sm font-semibold text-slate-700">
                Detalhes — {rows.length} ocorrências
              </span>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead>
                  <tr className="bg-slate-50 border-b border-slate-100">
                    <th className="th">País</th>
                    <th className="th">Tipo</th>
                    <th className="th">Código</th>
                    <th className="th text-right">Contagem</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-50">
                  {rows.map((r, i) => (
                    <tr key={i} className="hover:bg-slate-50/60 transition-colors">
                      <td className="td font-semibold">{r.country}</td>
                      <td className="td">
                        <span className={`inline-flex px-2 py-0.5 rounded text-xs font-medium
                          ${r.type === 'ICAO'
                            ? 'bg-brand-100 text-brand-700'
                            : 'bg-amber-100 text-amber-700'
                          }`}>
                          {r.type}
                        </span>
                      </td>
                      <td className="td text-slate-600 font-mono text-xs">{r.code}</td>
                      <td className="td text-right tabular-nums font-semibold text-slate-800">
                        {r.count.toLocaleString()}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </>
      )}
    </div>
  )
}
