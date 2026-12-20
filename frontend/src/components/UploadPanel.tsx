import { useRef, useState } from 'react'
import type { DragEvent } from 'react'
import { uploadFile } from '../api'
import type { Job } from '../types'

interface Props {
  apiKey: string
  onUploaded: (job: Job) => void
}

const EXTENSOES = ['.csv', '.xlsx', '.xls']
const ALIASES_CNPJ = ['cnpj', 'cnpjcompleto', 'cnpjbase', 'cnpjnum', 'documento', 'cnpjcpf']

function extensao(nome: string): string {
  const ponto = nome.lastIndexOf('.')
  return ponto >= 0 ? nome.slice(ponto).toLowerCase() : ''
}

/** Valida o cabeçalho de CSVs antes do upload (XLSX é validado no backend). */
async function verificarColunaCnpj(file: File): Promise<string | null> {
  if (extensao(file.name) !== '.csv') return null
  const texto = await file.slice(0, 8192).text()
  const primeira = texto.split(/\r?\n/)[0] ?? ''
  const pontoEVirgula = (primeira.match(/;/g) ?? []).length
  const virgulas = (primeira.match(/,/g) ?? []).length
  const separador = pontoEVirgula >= virgulas ? ';' : ','
  const colunas = primeira
    .split(separador)
    .map((c) => c.trim().replace(/^"|"$/g, '').toLowerCase().replace(/[_\s-]/g, ''))
  const encontrada = colunas.some((c) => c && (ALIASES_CNPJ.includes(c) || c.includes('cnpj')))
  if (encontrada) return null
  return `Nenhuma coluna de CNPJ encontrada no cabeçalho (${colunas.join(', ') || 'vazio'}).`
}

export default function UploadPanel({ apiKey, onUploaded }: Props) {
  const [arquivo, setArquivo] = useState<File | null>(null)
  const [aviso, setAviso] = useState<string | null>(null)
  const [erro, setErro] = useState<string | null>(null)
  const [sucesso, setSucesso] = useState<string | null>(null)
  const [enviando, setEnviando] = useState(false)
  const [arrastando, setArrastando] = useState(false)
  const inputRef = useRef<HTMLInputElement>(null)

  async function selecionar(file: File) {
    setErro(null)
    setSucesso(null)
    if (!EXTENSOES.includes(extensao(file.name))) {
      setArquivo(null)
      setAviso(null)
      setErro('Formato não suportado. Envie CSV, XLSX ou XLS.')
      return
    }
    setArquivo(file)
    setAviso(await verificarColunaCnpj(file))
  }

  function aoSoltar(evento: DragEvent<HTMLDivElement>) {
    evento.preventDefault()
    setArrastando(false)
    const file = evento.dataTransfer.files[0]
    if (file) void selecionar(file)
  }

  async function enviar() {
    if (!arquivo) return
    setEnviando(true)
    setErro(null)
    setSucesso(null)
    try {
      const job = await uploadFile(apiKey, arquivo)
      setSucesso(`Job ${job.job_id.slice(0, 8)} criado para ${job.arquivo ?? arquivo.name}.`)
      onUploaded(job)
      setArquivo(null)
      setAviso(null)
      if (inputRef.current) inputRef.current.value = ''
    } catch (e) {
      setErro(e instanceof Error ? e.message : 'Falha no upload.')
    } finally {
      setEnviando(false)
    }
  }

  return (
    <section className="painel">
      <header className="painel-topo">
        <div>
          <h2>Enviar arquivo</h2>
          <p>CSV, XLSX ou XLS com uma coluna de CNPJ. O cruzamento roda em background.</p>
        </div>
      </header>

      <div
        className={`dropzone${arrastando ? ' arrastando' : ''}`}
        onDragOver={(e) => {
          e.preventDefault()
          setArrastando(true)
        }}
        onDragLeave={() => setArrastando(false)}
        onDrop={aoSoltar}
        onClick={() => inputRef.current?.click()}
        role="button"
        tabIndex={0}
        onKeyDown={(e) => {
          if (e.key === 'Enter' || e.key === ' ') inputRef.current?.click()
        }}
      >
        <input
          ref={inputRef}
          type="file"
          accept=".csv,.xlsx,.xls"
          hidden
          onChange={(e) => {
            const file = e.target.files?.[0]
            if (file) void selecionar(file)
          }}
        />
        <strong>Arraste o arquivo aqui</strong>
        <span>ou clique para selecionar</span>
        {arquivo && (
          <span className="arquivo-escolhido">
            {arquivo.name} · {(arquivo.size / 1024).toFixed(0)} KB
          </span>
        )}
      </div>

      {aviso && <p className="aviso">{aviso} Você ainda pode enviar.</p>}
      {erro && <p className="erro">{erro}</p>}
      {sucesso && <p className="sucesso">{sucesso}</p>}

      <div className="acoes">
        <button className="primario" disabled={!arquivo || enviando} onClick={() => void enviar()}>
          {enviando ? 'Enviando…' : aviso ? 'Enviar mesmo assim' : 'Enviar para processamento'}
        </button>
      </div>
    </section>
  )
}
