import { useState } from 'react'
import type { FormEvent } from 'react'
import { consultarCnpj } from '../api'
import type { CnpjResultado } from '../types'
import { formatarCnpj } from '../utils'

interface Props {
  apiKey: string
}

function classeStatus(status?: string | null): string {
  const valor = (status ?? '').toUpperCase()
  if (valor === 'COINCIDE') return 'status status-done'
  if (valor === 'DIVERGENTE') return 'status status-processing'
  return 'status status-error'
}

export default function CnpjLookup({ apiKey }: Props) {
  const [cnpj, setCnpj] = useState('')
  const [resultado, setResultado] = useState<CnpjResultado | null>(null)
  const [erro, setErro] = useState<string | null>(null)
  const [buscando, setBuscando] = useState(false)

  async function buscar(evento: FormEvent<HTMLFormElement>) {
    evento.preventDefault()
    const digitos = cnpj.replace(/\D/g, '')
    if (digitos.length !== 14) {
      setErro('Informe os 14 dígitos do CNPJ.')
      return
    }
    setBuscando(true)
    setErro(null)
    setResultado(null)
    try {
      setResultado(await consultarCnpj(apiKey, digitos))
    } catch (e) {
      setErro(e instanceof Error ? e.message : 'Falha na consulta.')
    } finally {
      setBuscando(false)
    }
  }

  return (
    <section className="painel">
      <header className="painel-topo">
        <div>
          <h2>Consultar CNPJ</h2>
          <p>Cruza um único CNPJ entre o banco local e a API externa.</p>
        </div>
      </header>

      <form className="linha" onSubmit={buscar}>
        <input
          value={cnpj}
          onChange={(e) => setCnpj(e.target.value)}
          placeholder="00.000.000/0000-00"
          inputMode="numeric"
          aria-label="CNPJ"
        />
        <button className="primario" type="submit" disabled={buscando}>
          {buscando ? 'Consultando…' : 'Consultar'}
        </button>
      </form>

      {erro && <p className="erro">{erro}</p>}

      {resultado && (
        <article className="resultado">
          <header>
            <strong>{formatarCnpj(resultado.cnpj)}</strong>
            <span className={classeStatus(resultado.status_final)}>{resultado.status_final ?? 'SEM STATUS'}</span>
          </header>
          <dl>
            <div><dt>Status no banco</dt><dd>{resultado.status_db ?? '—'}</dd></div>
            <div><dt>Motivo (banco)</dt><dd>{resultado.motivo_db ?? '—'}</dd></div>
            <div><dt>Status na API</dt><dd>{resultado.status_api ?? '—'}</dd></div>
            <div><dt>Razão social (API)</dt><dd>{resultado.razao_social_api || '—'}</dd></div>
            <div><dt>Nome fantasia (API)</dt><dd>{resultado.nome_fantasia_api || '—'}</dd></div>
            <div><dt>Erro da API</dt><dd>{resultado.erro_api || '—'}</dd></div>
          </dl>
        </article>
      )}
    </section>
  )
}
