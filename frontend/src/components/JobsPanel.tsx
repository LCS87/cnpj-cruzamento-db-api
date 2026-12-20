import { useCallback, useEffect, useMemo, useState } from 'react'
import { baixarExportacao, baixarResultado, listJobs } from '../api'
import type { FormatoExport } from '../api'
import type { Job } from '../types'
import { formatarData, formatarDuracao, numero } from '../utils'

interface Props {
  apiKey: string
  refreshKey: number
}

const ROTULOS: Record<Job['status'], string> = {
  pending: 'Na fila',
  processing: 'Processando',
  done: 'Concluído',
  error: 'Erro',
}

export default function JobsPanel({ apiKey, refreshKey }: Props) {
  const [jobs, setJobs] = useState<Job[]>([])
  const [erro, setErro] = useState<string | null>(null)
  const [carregando, setCarregando] = useState(false)
  const [baixando, setBaixando] = useState<string | null>(null)

  const carregar = useCallback(
    async (silencioso = false) => {
      if (!silencioso) setCarregando(true)
      try {
        setJobs(await listJobs(apiKey))
        setErro(null)
      } catch (e) {
        setErro(e instanceof Error ? e.message : 'Falha ao listar jobs.')
      } finally {
        if (!silencioso) setCarregando(false)
      }
    },
    [apiKey],
  )

  useEffect(() => {
    void carregar()
  }, [carregar, refreshKey])

  const temAtivos = useMemo(
    () => jobs.some((j) => j.status === 'pending' || j.status === 'processing'),
    [jobs],
  )

  useEffect(() => {
    if (!temAtivos) return
    const id = window.setInterval(() => void carregar(true), 2000)
    return () => window.clearInterval(id)
  }, [temAtivos, carregar])

  async function baixar(job: Job, formato: 'csv' | FormatoExport) {
    const chave = `${job.job_id}:${formato}`
    setBaixando(chave)
    setErro(null)
    try {
      if (formato === 'csv') {
        await baixarResultado(apiKey, job)
      } else {
        await baixarExportacao(apiKey, job, formato)
      }
    } catch (e) {
      setErro(e instanceof Error ? e.message : 'Falha no download.')
    } finally {
      setBaixando(null)
    }
  }

  return (
    <section className="painel">
      <header className="painel-topo">
        <div>
          <h2>Jobs</h2>
          <p>Histórico persistido; atualiza sozinho enquanto houver job em execução.</p>
        </div>
        <button onClick={() => void carregar()} disabled={carregando}>
          {carregando ? 'Atualizando…' : 'Atualizar'}
        </button>
      </header>

      {erro && <p className="erro">{erro}</p>}
      {!jobs.length && !carregando && <p className="vazio">Nenhum job ainda. Envie um arquivo para começar.</p>}

      <div className="jobs">
        {jobs.map((job) => {
          const ativo = job.status === 'pending' || job.status === 'processing'
          return (
            <article key={job.job_id} className="job">
              <div className="job-topo">
                <div>
                  <strong>{job.arquivo ?? job.job_id}</strong>
                  <span className="job-id">{job.job_id.slice(0, 8)} · {formatarData(job.criado_em)}</span>
                </div>
                <span className={`status status-${job.status}`}>{ROTULOS[job.status]}</span>
              </div>

              {ativo && (
                <div className="progresso" aria-label="Progresso do job">
                  <div style={{ width: `${Math.min(100, job.progresso_pct)}%` }} />
                  <span>
                    {numero.format(job.processados)} / {job.total == null ? '?' : numero.format(job.total)} ·{' '}
                    {job.progresso_pct.toFixed(0)}%
                  </span>
                </div>
              )}

              {job.mensagem && <p className={job.status === 'error' ? 'erro' : 'nota'}>{job.mensagem}</p>}

              <div className="job-stats">
                <span>Coincidem: <b>{numero.format(job.coincide ?? 0)}</b></span>
                <span>Divergem: <b>{numero.format(job.divergente ?? 0)}</b></span>
                <span>Erros: <b>{numero.format(job.erros ?? 0)}</b></span>
                <span>Tempo: <b>{formatarDuracao(job.tempo_segundos)}</b></span>
              </div>

              {job.status === 'done' && (
                <div className="acoes">
                  {(['csv', 'xlsx', 'pdf'] as const).map((formato) => {
                    const chave = `${job.job_id}:${formato}`
                    return (
                      <button
                        key={formato}
                        className="secundario"
                        disabled={baixando === chave}
                        onClick={() => void baixar(job, formato)}
                      >
                        {baixando === chave ? 'Baixando…' : `Baixar ${formato.toUpperCase()}`}
                      </button>
                    )
                  })}
                </div>
              )}
            </article>
          )
        })}
      </div>
    </section>
  )
}
