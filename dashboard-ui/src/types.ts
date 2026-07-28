// ─── Types matching FastAPI response shapes ───────────────────────────────────

export interface DashboardStats {
  total: number
  paises: number
  sem_data: number
  inuteis: number
  por_status: Record<string, number>
  docs_novos: number
  top_paises: { country: string; total: number }[]
}

export interface DocumentItem {
  id: number
  country: string
  type: string
  subtype: string
  year: string
  status: string
}

export interface DocumentsResponse {
  total: number
  page: number
  limit: number
  pages: number
  items: DocumentItem[]
  countries: string[]
  years: string[]
}

export interface ErrorRow {
  country: string
  type: string
  code: string
  count: number
}

export interface PipelineStatus {
  status: string          // idle | running | completed | error
  iniciado_em: string | null
  concluido_em: string | null
  duracao_s: number | null
  codigo_saida: number | null
  ultimo_log: string | null
}

export interface PipelineSummary {
  gerado_em: string
  total_modelos: number
  contagens: Record<string, number>
  requer_atencao: number
}
