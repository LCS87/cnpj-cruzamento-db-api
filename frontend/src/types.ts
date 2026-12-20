export type JobStatus = 'pending' | 'processing' | 'done' | 'error'

export interface Job {
  job_id: string
  status: JobStatus
  arquivo?: string | null
  total?: number | null
  processados: number
  progresso_pct: number
  coincide?: number | null
  divergente?: number | null
  erros?: number | null
  tempo_segundos?: number | null
  download_url?: string | null
  arquivo_saida?: string | null
  mensagem?: string | null
  criado_em?: string | null
  atualizado_em?: string | null
}

export interface CnpjResultado {
  cnpj: string
  status_db?: string | null
  motivo_db?: string | null
  status_api?: string | null
  razao_social_api?: string | null
  nome_fantasia_api?: string | null
  status_final?: string | null
  erro_api?: string | null
}

export interface Health {
  status: string
  db: string
  api_token: string
  auth: string
}

export interface CacheStats {
  ativo: boolean
  entradas?: number
  validas?: number
  ttl_dias?: number
  caminho?: string
  erro?: string
}
