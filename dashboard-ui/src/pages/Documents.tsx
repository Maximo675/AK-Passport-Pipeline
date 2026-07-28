import React, { useEffect, useState, useCallback } from 'react'
import { ChevronLeft, ChevronRight, RefreshCw } from 'lucide-react'
import PageHeader   from '../components/PageHeader'
import StatusBadge  from '../components/StatusBadge'
import { fetchDocuments, updateDocumentStatus } from '../api'
import type { DocumentItem, DocumentsResponse } from '../types'

const STATUSES = ['active', 'unusable', 'review']

export default function Documents() {
  const [data,    setData]    = useState<DocumentsResponse | null>(null)
  const [loading, setLoading] = useState(true)
  const [error,   setError]   = useState<string | null>(null)

  const [page,        setPage]        = useState(1)
  const [filterCountry, setFilterCountry] = useState('')
  const [filterStatus,  setFilterStatus]  = useState('')
  const [filterYear,    setFilterYear]    = useState('')
  const [updating,    setUpdating]    = useState<number | null>(null)

  const load = useCallback(() => {
    setLoading(true)
    setError(null)
    fetchDocuments({ page, limit: 50, country: filterCountry, status: filterStatus, year: filterYear })
      .then(setData)
      .catch(e => setError(String(e)))
      .finally(() => setLoading(false))
  }, [page, filterCountry, filterStatus, filterYear])

  useEffect(() => { load() }, [load])

  // Reset to page 1 when filters change
  useEffect(() => { setPage(1) }, [filterCountry, filterStatus, filterYear])

  const handleStatusChange = async (doc: DocumentItem, newStatus: string) => {
    if (newStatus === doc.status) return
    setUpdating(doc.id)
    try {
      await updateDocumentStatus(doc.id, newStatus)
      setData(prev => prev ? {
        ...prev,
        items: prev.items.map(d => d.id === doc.id ? { ...d, status: newStatus } : d),
      } : prev)
    } catch (e) {
      alert(String(e))
    } finally {
      setUpdating(null)
    }
  }

  const countries = data?.countries ?? []
  const years     = data?.years     ?? []

  return (
    <div className="p-8 space-y-6">
      <PageHeader
        title="Documentos"
        subtitle={data ? `${data.total.toLocaleString()} documentos no banco` : ''}
      >
        <button
          onClick={load}
          className="flex items-center gap-2 px-4 py-2 text-sm font-medium text-slate-600 bg-white border border-slate-200 rounded-lg hover:bg-slate-50 transition-colors"
        >
          <RefreshCw size={14} className={loading ? 'animate-spin' : ''} />
          Atualizar
        </button>
      </PageHeader>

      {/* Filters */}
      <div className="flex flex-wrap gap-3 px-8">
        <select
          value={filterCountry}
          onChange={e => setFilterCountry(e.target.value)}
          className="select-field"
        >
          <option value="">Todos os países</option>
          {countries.map(c => <option key={c} value={c}>{c}</option>)}
        </select>

        <select
          value={filterStatus}
          onChange={e => setFilterStatus(e.target.value)}
          className="select-field"
        >
          <option value="">Todos os status</option>
          {STATUSES.map(s => <option key={s} value={s}>{s}</option>)}
        </select>

        <select
          value={filterYear}
          onChange={e => setFilterYear(e.target.value)}
          className="select-field"
        >
          <option value="">Todos os anos</option>
          {years.map(y => <option key={y} value={y}>{y}</option>)}
        </select>
      </div>

      {/* Table */}
      <div className="mx-8 bg-white rounded-xl border border-slate-100 shadow-sm overflow-hidden">
        {loading ? (
          <div className="flex items-center justify-center py-20">
            <div className="w-8 h-8 border-4 border-brand-200 border-t-brand-600 rounded-full animate-spin" />
          </div>
        ) : error ? (
          <div className="m-6 p-4 rounded-lg bg-red-50 border border-red-200 text-red-700 text-sm">
            {error}
          </div>
        ) : (
          <>
            <table className="w-full text-sm">
              <thead>
                <tr className="border-b border-slate-100 bg-slate-50">
                  <th className="th">ID</th>
                  <th className="th">País</th>
                  <th className="th">Tipo</th>
                  <th className="th">Subtipo</th>
                  <th className="th">Ano</th>
                  <th className="th">Status</th>
                  <th className="th">Ação</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-50">
                {data?.items.map(doc => (
                  <tr key={doc.id} className="hover:bg-slate-50/60 transition-colors">
                    <td className="td text-slate-400 tabular-nums">{doc.id}</td>
                    <td className="td font-semibold">{doc.country}</td>
                    <td className="td text-slate-600">{doc.type}</td>
                    <td className="td text-slate-600">{doc.subtype}</td>
                    <td className="td text-slate-500 tabular-nums">{doc.year || '—'}</td>
                    <td className="td"><StatusBadge status={doc.status} /></td>
                    <td className="td">
                      <select
                        value={doc.status}
                        onChange={e => handleStatusChange(doc, e.target.value)}
                        disabled={updating === doc.id}
                        className="text-xs border border-slate-200 rounded-md px-2 py-1 bg-white text-slate-700 disabled:opacity-50 hover:border-brand-400 focus:outline-none focus:ring-2 focus:ring-brand-200"
                      >
                        {STATUSES.map(s => <option key={s} value={s}>{s}</option>)}
                      </select>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>

            {/* Pagination */}
            {data && data.pages > 1 && (
              <div className="flex items-center justify-between px-6 py-4 border-t border-slate-100 bg-slate-50/50">
                <span className="text-xs text-slate-500">
                  Página {data.page} de {data.pages} · {data.total.toLocaleString()} documentos
                </span>
                <div className="flex gap-1">
                  <PageBtn
                    onClick={() => setPage(p => Math.max(1, p - 1))}
                    disabled={page <= 1}
                    icon={<ChevronLeft size={14} />}
                  />
                  {Array.from({ length: Math.min(7, data.pages) }, (_, i) => {
                    const p = Math.max(1, Math.min(data.pages - 6, page - 3)) + i
                    return (
                      <PageBtn
                        key={p}
                        onClick={() => setPage(p)}
                        active={p === page}
                        label={String(p)}
                      />
                    )
                  })}
                  <PageBtn
                    onClick={() => setPage(p => Math.min(data.pages, p + 1))}
                    disabled={page >= data.pages}
                    icon={<ChevronRight size={14} />}
                  />
                </div>
              </div>
            )}
          </>
        )}
      </div>
    </div>
  )
}

function PageBtn({
  onClick, disabled, active, label, icon,
}: {
  onClick: () => void
  disabled?: boolean
  active?: boolean
  label?: string
  icon?: React.ReactNode
}) {
  return (
    <button
      onClick={onClick}
      disabled={disabled}
      className={`
        w-8 h-8 flex items-center justify-center rounded-lg text-xs font-medium transition-colors
        ${active
          ? 'bg-brand-600 text-white'
          : 'bg-white border border-slate-200 text-slate-600 hover:bg-slate-50 disabled:opacity-40'
        }
      `}
    >
      {icon ?? label}
    </button>
  )
}

// Tailwind @layer components can't be used in TSX directly, so we add them globally in index.css
// These classes are referenced in JSX so we export something to prevent tree-shaking
export {}
