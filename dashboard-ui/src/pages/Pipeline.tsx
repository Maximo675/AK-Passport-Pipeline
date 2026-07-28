import React, { useEffect, useState, useRef } from 'react'
import { Play, RefreshCw, CheckCircle, XCircle, Clock, Loader } from 'lucide-react'
import PageHeader   from '../components/PageHeader'
import StatusBadge  from '../components/StatusBadge'
import { fetchPipelineStatus, fetchPipelineSummary, runPipeline } from '../api'
import type { PipelineStatus, PipelineSummary } from '../types'

function StateIcon({ state }: { state: string }) {
  switch (state) {
    case 'running':   return <Loader size={20} className="text-blue-500 animate-spin" />
    case 'completed': return <CheckCircle size={20} className="text-emerald-500" />
    case 'error':     return <XCircle size={20} className="text-red-500" />
    default:          return <Clock size={20} className="text-slate-400" />
  }
}

export default function Pipeline() {
  const [status,   setStatus]   = useState<PipelineStatus | null>(null)
  const [summary,  setSummary]  = useState<PipelineSummary | null>(null)
  const [loading,  setLoading]  = useState(true)
  const [running,  setRunning]  = useState(false)
  const pollRef = useRef<ReturnType<typeof setInterval> | null>(null)

  const loadAll = () => {
    return Promise.all([
      fetchPipelineStatus().then(setStatus).catch(() => {}),
      fetchPipelineSummary().then(setSummary).catch(() => {}),
    ])
  }

  useEffect(() => {
    loadAll().finally(() => setLoading(false))
  }, [])

  // Poll while running
  useEffect(() => {
    if (status?.status === 'running') {
      pollRef.current = setInterval(() => loadAll(), 5000)
    }
    return () => {
      if (pollRef.current) clearInterval(pollRef.current)
    }
  }, [status?.status])

  const handleRun = async () => {
    if (!confirm('Iniciar pipeline completo agora?')) return
    setRunning(true)
    try {
      await runPipeline()
      await loadAll()
    } catch (e) {
      alert(String(e))
    } finally {
      setRunning(false)
    }
  }

  return (
    <div className="p-8 space-y-6">
      <PageHeader
        title="Pipeline"
        subtitle="Controle e monitoramento do pipeline AK Passport"
      >
        <div className="flex gap-2">
          <button
            onClick={() => loadAll()}
            className="flex items-center gap-2 px-4 py-2 text-sm font-medium text-slate-600 bg-white border border-slate-200 rounded-lg hover:bg-slate-50 transition-colors"
          >
            <RefreshCw size={14} />
            Atualizar
          </button>
          <button
            onClick={handleRun}
            disabled={running || status?.state === 'running'}
            className="flex items-center gap-2 px-4 py-2 text-sm font-semibold text-white bg-brand-600 hover:bg-brand-700 disabled:opacity-50 disabled:cursor-not-allowed rounded-lg transition-colors shadow-sm"
          >
            <Play size={14} />
            {running ? 'Iniciando…' : 'Rodar Pipeline'}
          </button>
        </div>
      </PageHeader>

      {loading ? (
        <div className="flex items-center justify-center py-20">
          <div className="w-8 h-8 border-4 border-brand-200 border-t-brand-600 rounded-full animate-spin" />
        </div>
      ) : (
        <div className="grid grid-cols-1 xl:grid-cols-2 gap-6 px-8">
          {/* Status card */}
          <div className="bg-white rounded-xl border border-slate-100 shadow-sm p-6 space-y-5">
            <h2 className="text-sm font-semibold text-slate-700">Status atual</h2>
            {status ? (
              <div className="space-y-4">
                <div className="flex items-center gap-3">
                  <StateIcon state={status.status} />
                  <StatusBadge status={status.status} />
                </div>
                {status.iniciado_em && (
                  <InfoRow label="Iniciado em" value={new Date(status.iniciado_em).toLocaleString('pt-BR')} />
                )}
                {status.concluido_em && (
                  <InfoRow label="Finalizado em" value={new Date(status.concluido_em).toLocaleString('pt-BR')} />
                )}
                {status.duracao_s != null && (
                  <InfoRow label="Duração" value={`${status.duracao_s.toFixed(1)}s`} />
                )}
                {status.codigo_saida != null && (
                  <InfoRow label="Código de saída" value={String(status.codigo_saida)} mono />
                )}
                {status.ultimo_log && (
                  <div className="p-3 rounded-lg bg-slate-50 text-xs text-slate-600 font-mono leading-relaxed whitespace-pre-wrap">
                    {status.ultimo_log}
                  </div>
                )}
              </div>
            ) : (
              <p className="text-sm text-slate-400">Nenhum dado de status disponível.</p>
            )}
          </div>

          {/* Summary card */}
          <div className="bg-white rounded-xl border border-slate-100 shadow-sm p-6 space-y-5">
            <h2 className="text-sm font-semibold text-slate-700">Resumo do último relatório</h2>
            {summary ? (
              <div className="space-y-4">
                <div className="flex items-center justify-between">
                  <span className="text-xs text-slate-500">Gerado em</span>
                  <span className="text-xs font-medium text-slate-700">
                    {new Date(summary.gerado_em).toLocaleString('pt-BR')}
                  </span>
                </div>
                <div className="flex items-center justify-between">
                  <span className="text-xs text-slate-500">Total modelos</span>
                  <span className="text-lg font-bold text-brand-700 tabular-nums">
                    {summary.total_modelos.toLocaleString()}
                  </span>
                </div>
                {summary.requer_atencao > 0 && (
                  <div className="p-3 rounded-lg bg-amber-50 border border-amber-200 text-sm text-amber-700 font-medium">
                    ⚠ {summary.requer_atencao} modelos requerem atenção
                  </div>
                )}
                <div className="space-y-2 mt-2">
                  <p className="text-xs text-slate-500 font-medium uppercase tracking-wide">Contagens</p>
                  {Object.entries(summary.contagens).map(([k, v]) => (
                    <div key={k} className="flex items-center gap-3">
                      <div className="flex-1 bg-slate-100 rounded-full h-2 overflow-hidden">
                        <div
                          className="bg-brand-500 h-full rounded-full transition-all"
                          style={{ width: `${summary.total_modelos ? (v / summary.total_modelos) * 100 : 0}%` }}
                        />
                      </div>
                      <span className="text-xs text-slate-500 w-28 truncate text-right">{k}</span>
                      <span className="text-xs font-semibold text-slate-700 tabular-nums w-10 text-right">{v}</span>
                    </div>
                  ))}
                </div>
              </div>
            ) : (
              <p className="text-sm text-slate-400">Relatório não disponível (rode o pipeline primeiro).</p>
            )}
          </div>
        </div>
      )}
    </div>
  )
}

function InfoRow({ label, value, mono }: { label: string; value: string; mono?: boolean }) {
  return (
    <div className="flex items-start justify-between gap-4">
      <span className="text-xs text-slate-500 shrink-0">{label}</span>
      <span className={`text-xs font-medium text-slate-700 text-right ${mono ? 'font-mono' : ''}`}>
        {value}
      </span>
    </div>
  )
}
