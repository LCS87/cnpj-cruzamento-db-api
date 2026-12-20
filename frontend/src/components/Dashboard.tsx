import { useEffect, useMemo, useState } from 'react'
import { getCacheStats, listJobs } from '../api'
import type { CacheStats, Job } from '../types'
import { numero, percentual } from '../utils'

interface Props {
  apiKey: string
  refreshKey: number
}

function Barra({ rotulo, valor, total, cor }: { rotulo: string; valor: number; total: number; cor: string }) {
  return (
    <div className="barra-linha">
      <span>{rotulo}</span>
      <div className="barra">
        <div className={`barra-valor ${cor}`} style={{ width: `${percentual(valor, total)}%` }} />
      </div>
      <b>{numero.format(valor)}</b>
    </div>
  )
}

export default function Dashboard({ apiKey, refreshKey }: Props) {
  const [jobs, setJobs] = useState<Job[]>([])
  const [cache, setCache] = useState<CacheStats | null>(null)
  const [erro, setErro] = useState<string | null>(null)

  useEffect(() => {
    let cancelado = false
    async function carregar() {
      try {
        const [lista, estatisticas] = await Promise.all([listJobs(apiKey), getCacheStats(apiKey)])
        if (!cancelado) {
          setJobs(lista)
          setCache(estatisticas)
          setErro(null)
        }
      } catch (e) {
        if (!cancelado) setErro(e instanceof Error ? e.message : 'Falha ao carregar o dashboard.')
      }
    }
    void carregar()
    return () => {
      cancelado = true
    }
  }, [apiKey, refreshKey])

  const resumo = useMemo(
    () =>
      jobs.reduce(
        (acc, job) => ({
          coincide: acc.coincide + (job.coincide ?? 0),
          divergente: acc.divergente + (job.divergente ?? 0),
          erros: acc.erros + (job.erros ?? 0),
          processados: acc.processados + job.processados,
          concluidos: acc.concluidos + (job.status === 'done' ? 1 : 0),
          ativos: acc.ativos + (job.status === 'pending' || job.status === 'processing' ? 1 : 0),
          falhos: acc.falhos + (job.status === 'error' ? 1 : 0),
        }),
        { coincide: 0, divergente: 0, erros: 0, processados: 0, concluidos: 0, ativos: 0, falhos: 0 },
      ),
    [jobs],
  )

  const totalResultados = resumo.coincide + resumo.divergente + resumo.erros
  const jobsComResultado = useMemo(
    () => jobs.filter((j) => j.status === 'done').slice(0, 6),
    [jobs],
  )

  return (
    <section className="painel">
      <header className="painel-topo">
        <div>
          <h2>Dashboard</h2>
          <p>Visão agregada dos jobs e do cache de consultas.</p>
        </div>
      </header>

      {erro && <p className="erro">{erro}</p>}

      <div className="cards">
        <article className="card"><span>Jobs</span><b>{numero.format(jobs.length)}</b><small>{resumo.concluidos} concluídos</small></article>
        <article className="card"><span>Em execução</span><b>{numero.format(resumo.ativos)}</b><small>{resumo.falhos} com erro</small></article>
        <article className="card"><span>CNPJs processados</span><b>{numero.format(resumo.processados)}</b><small>somando todos os jobs</small></article>
        <article className="card">
          <span>Cache de API</span>
          <b>{cache?.ativo ? numero.format(cache.entradas ?? 0) : 'off'}</b>
          <small>{cache?.ativo ? `${numero.format(cache.validas ?? 0)} válidos · TTL ${cache.ttl_dias ?? '?'}d` : 'desativado'}</small>
        </article>
      </div>

      <div className="duas-colunas">
        <article className="bloco">
          <h3>Resultados agregados</h3>
          <p className="nota">Somatório de todos os jobs concluídos (ou em andamento).</p>
          <Barra rotulo="Coincidem" valor={resumo.coincide} total={totalResultados} cor="verde" />
          <Barra rotulo="Divergem" valor={resumo.divergente} total={totalResultados} cor="ambar" />
          <Barra rotulo="Erros" valor={resumo.erros} total={totalResultados} cor="vermelho" />
          <p className="nota">{numero.format(totalResultados)} resultados no total.</p>
        </article>

        <article className="bloco">
          <h3>Últimos jobs concluídos</h3>
          {!jobsComResultado.length && <p className="vazio">Nenhum job concluído ainda.</p>}
          {jobsComResultado.map((job) => {
            const total = (job.coincide ?? 0) + (job.divergente ?? 0) + (job.erros ?? 0)
            return (
              <div key={job.job_id} className="mini-job">
                <span title={job.arquivo ?? job.job_id}>{(job.arquivo ?? job.job_id).slice(0, 28)}</span>
                <div className="barra empilhada" title={`${job.coincide ?? 0} coincidem, ${job.divergente ?? 0} divergem, ${job.erros ?? 0} erros`}>
                  <div className="verde" style={{ width: `${percentual(job.coincide ?? 0, total)}%` }} />
                  <div className="ambar" style={{ width: `${percentual(job.divergente ?? 0, total)}%` }} />
                  <div className="vermelho" style={{ width: `${percentual(job.erros ?? 0, total)}%` }} />
                </div>
                <b>{numero.format(total)}</b>
              </div>
            )
          })}
        </article>
      </div>
    </section>
  )
}
