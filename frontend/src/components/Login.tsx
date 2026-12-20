import { useState } from 'react'
import type { FormEvent } from 'react'
import { listJobs } from '../api'

interface Props {
  onEntrar: (chave: string) => void
}

export default function Login({ onEntrar }: Props) {
  const [chave, setChave] = useState('')
  const [erro, setErro] = useState<string | null>(null)
  const [validando, setValidando] = useState(false)

  async function enviar(evento: FormEvent<HTMLFormElement>) {
    evento.preventDefault()
    const limpa = chave.trim()
    if (!limpa) {
      setErro('Informe a API key.')
      return
    }
    setValidando(true)
    setErro(null)
    try {
      await listJobs(limpa, 1) // valida a chave antes de entrar
      onEntrar(limpa)
    } catch (e) {
      setErro(e instanceof Error ? e.message : 'Falha ao validar a chave.')
    } finally {
      setValidando(false)
    }
  }

  return (
    <div className="login">
      <form className="login-card" onSubmit={enviar}>
        <div className="login-logo">CNPJ</div>
        <h1>Cruzamento DB × API</h1>
        <p className="login-sub">
          Informe uma API key para acessar. Gere uma com{' '}
          <code>python -m api.keygen</code>.
        </p>
        <label htmlFor="chave">API key</label>
        <input
          id="chave"
          type="password"
          autoFocus
          autoComplete="off"
          placeholder="cnpj_..."
          value={chave}
          onChange={(e) => setChave(e.target.value)}
        />
        {erro && <p className="erro">{erro}</p>}
        <button type="submit" className="primario" disabled={validando}>
          {validando ? 'Validando…' : 'Entrar'}
        </button>
        <p className="login-nota">A chave fica apenas no seu navegador (localStorage).</p>
      </form>
    </div>
  )
}
