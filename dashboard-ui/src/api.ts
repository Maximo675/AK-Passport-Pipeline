import type {
  DashboardStats,
  DocumentsResponse,
  ErrorRow,
  PipelineStatus,
  PipelineSummary,
} from './types'

async function get<T>(path: string): Promise<T> {
  const res = await fetch(path)
  if (!res.ok) {
    const body = await res.text().catch(() => '')
    throw new Error(`${res.status} ${res.statusText}${body ? ': ' + body : ''}`)
  }
  return res.json() as Promise<T>
}

async function put<T>(path: string, body: unknown): Promise<T> {
  const res = await fetch(path, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
  if (!res.ok) {
    const b = await res.text().catch(() => '')
    throw new Error(`${res.status} ${res.statusText}${b ? ': ' + b : ''}`)
  }
  return res.json() as Promise<T>
}

async function post<T>(path: string, body?: unknown): Promise<T> {
  const res = await fetch(path, {
    method: 'POST',
    headers: body ? { 'Content-Type': 'application/json' } : {},
    body: body ? JSON.stringify(body) : undefined,
  })
  if (!res.ok) {
    const b = await res.text().catch(() => '')
    throw new Error(`${res.status} ${res.statusText}${b ? ': ' + b : ''}`)
  }
  return res.json() as Promise<T>
}

// ─── Dashboard ────────────────────────────────────────────────────────────────

export const fetchStats = () => get<DashboardStats>('/dashboard/stats')

export const fetchDocuments = (params: {
  page?: number
  limit?: number
  country?: string
  status?: string
  year?: string
}) => {
  const q = new URLSearchParams()
  if (params.page)    q.set('page',    String(params.page))
  if (params.limit)   q.set('limit',   String(params.limit))
  if (params.country) q.set('country', params.country)
  if (params.status)  q.set('status',  params.status)
  if (params.year)    q.set('year',    params.year)
  return get<DocumentsResponse>(`/dashboard/documents?${q}`)
}

export const updateDocumentStatus = (id: number, status: string) =>
  put<{ id: number; status: string }>(`/dashboard/documents/${id}/status`, { status })

export const fetchGalleryCountries = () => get<string[]>('/dashboard/gallery')

export const fetchGalleryImages = (country: string) =>
  get<string[]>(`/dashboard/gallery/${country}`)

export const galleryImageUrl = (country: string, filename: string) =>
  `/dashboard/gallery/${country}/${filename}`

export const fetchErrorReport = (country?: string) => {
  const q = country ? `?country=${country}` : ''
  return get<ErrorRow[]>(`/dashboard/reports/errors${q}`)
}

// ─── Pipeline ─────────────────────────────────────────────────────────────────

export const fetchPipelineStatus = () => get<PipelineStatus>('/pipeline/status')

export const fetchPipelineSummary = () => get<PipelineSummary>('/pipeline/relatorio/resumo')

export const runPipeline = (countries?: string[]) =>
  post<{ message: string; run_id: string }>('/pipeline/run', countries?.length ? { countries } : undefined)
