import type { CacheStats, CnpjResultado, Health, Job } from './types'

const JSON_HEADERS: HeadersInit = { Accept: 'application/json' }

export class ApiError extends Error {
  status: number

  constructor(status: number, message: string) {
    super(message)
    this.name = 'ApiError'
    this.status = status
  }
}

async function lancarErro(res: Response): Promise<never> {
  let detalhe = `Erro HTTP ${res.status}`
  try {
    const corpo = (await res.json()) as { detail?: unknown }
    if (typeof corpo.detail === 'string') detalhe = corpo.detail
  } catch {
    // corpo não-JSON: mantém a mensagem padrão
  }
  throw new ApiError(res.status, detalhe)
}

function headersAutenticados(apiKey: string): HeadersInit {
  return { ...JSON_HEADERS, 'X-API-Key': apiKey }
}

export async function getHealth(): Promise<Health> {
  const res = await fetch('/v1/health', { headers: JSON_HEADERS })
  if (!res.ok) return lancarErro(res)
  return res.json()
}

export async function listJobs(apiKey: string, limite = 50): Promise<Job[]> {
  const res = await fetch(`/v1/cruzamento/jobs?limite=${limite}`, {
    headers: headersAutenticados(apiKey),
  })
  if (!res.ok) return lancarErro(res)
  return res.json()
}

export async function uploadFile(apiKey: string, file: File): Promise<Job> {
  const dados = new FormData()
  dados.append('file', file)
  const res = await fetch('/v1/cruzamento/upload', {
    method: 'POST',
    headers: { 'X-API-Key': apiKey },
    body: dados,
  })
  if (!res.ok) return lancarErro(res)
  return res.json()
}

export async function consultarCnpj(apiKey: string, cnpj: string): Promise<CnpjResultado> {
  const res = await fetch(`/v1/cnpj/${encodeURIComponent(cnpj)}`, {
    headers: headersAutenticados(apiKey),
  })
  if (!res.ok) return lancarErro(res)
  return res.json()
}

export async function getCacheStats(apiKey: string): Promise<CacheStats> {
  const res = await fetch('/v1/cache/stats', { headers: headersAutenticados(apiKey) })
  if (!res.ok) return lancarErro(res)
  return res.json()
}

export async function baixarResultado(apiKey: string, job: Job): Promise<void> {
  const res = await fetch(`/v1/cruzamento/${job.job_id}/download`, {
    headers: { 'X-API-Key': apiKey },
  })
  if (!res.ok) return lancarErro(res)
  const blob = await res.blob()
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = job.arquivo_saida ?? `${job.job_id}_CRUZAMENTO.csv`
  document.body.appendChild(link)
  link.click()
  link.remove()
  URL.revokeObjectURL(url)
}
