import { useEffect, useState } from 'react'
import { getHealth } from './api'
import type { Health, Job } from './types'
import Login from './components/Login'
import UploadPanel from './components/UploadPanel'
import JobsPanel from './components/JobsPanel'
import CnpjLookup from './components/CnpjLookup'
import Dashboard from './components/Dashboard'

type Aba = 'dashboard' | 'upload' | 'jobs' | 'consulta'

const CHAVE_STORAGE = 'cnpj_api_key'

function Indicador({ rotulo, valor, ok }: { rotulo: string; valor: string; ok: boolean }) {
  return (
    <div className="indicador" title={valor}>
      <span className={`ponto ${ok ? 'ok' : 'ruim'}`} />
      <div>
        <small>{rotulo}</small>
        <strong>{valor}</strong>
      </div>
    </div>
  )
}

export default function App() {
  const [apiKey, setApiKey] = useState(() => localStorage.getItem(CHAVE_STORAGE) ?? '')
  const [aba, setAba] = useState<Aba>('dashboard')
  const [health, setHealth] = useState<Health | null>(null)
  const [refreshKey, setRefreshKey] = useState(0)

  useEffect(() => {
    getHealth()
      .then(setHealth)
      .catch(() => setHealth(null))
  }, [apiKey])

  function entrar(chave: string) {
    localStorage.setItem(CHAVE_STORAGE, chave)
    setApiKey(chave)
    setAba('dashboard')
  }

  function sair() {
    localStorage.removeItem(CHAVE_STORAGE)
    setApiKey('')
  }

  function aoEnviar(_job: Job) {
    setAba('jobs')
    setRefreshKey((k) => k + 1)
  }

  if (!apiKey) return <Login onEntrar={entrar} />

  const abas: { id: Aba; rotulo: string }[] = [
    { id: 'dashboard', rotulo: 'Dashboard' },
    { id: 'upload', rotulo: 'Enviar' },
    { id: 'jobs', rotulo: 'Jobs' },
    { id: 'consulta', rotulo: 'Consultar CNPJ' },
  ]

  return (
    <div className="app">
      <header className="app-header">
        <div className="marca">
          <span className="logo">CNPJ</span>
          <div>
            <h1>Cruzamento DB × API</h1>
            <p>Painel operacional</p>
          </div>
        </div>
        <div className="saude">
          <Indicador rotulo="Banco" valor={health?.db ?? '…'} ok={health?.db === 'online'} />
          <Indicador rotulo="Token API" valor={health?.api_token ?? '…'} ok={health?.api_token === 'configurado'} />
          <button className="secundario" onClick={sair}>Sair</button>
        </div>
      </header>

      <nav className="abas">
        {abas.map((item) => (
          <button
            key={item.id}
            className={aba === item.id ? 'ativa' : ''}
            onClick={() => setAba(item.id)}
          >
            {item.rotulo}
          </button>
        ))}
      </nav>

      <main>
        {aba === 'dashboard' && <Dashboard apiKey={apiKey} refreshKey={refreshKey} />}
        {aba === 'upload' && <UploadPanel apiKey={apiKey} onUploaded={aoEnviar} />}
        {aba === 'jobs' && <JobsPanel apiKey={apiKey} refreshKey={refreshKey} />}
        {aba === 'consulta' && <CnpjLookup apiKey={apiKey} />}
      </main>

      <footer className="app-footer">
        CNPJ Cruzamento · dados locais da Receita + API Invertexto
      </footer>
    </div>
  )
}
