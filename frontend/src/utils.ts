export const numero = new Intl.NumberFormat('pt-BR')

export function formatarCnpj(digitos: string): string {
  const d = digitos.replace(/\D/g, '')
  if (d.length !== 14) return digitos
  return `${d.slice(0, 2)}.${d.slice(2, 5)}.${d.slice(5, 8)}/${d.slice(8, 12)}-${d.slice(12)}`
}

export function formatarData(iso?: string | null): string {
  if (!iso) return '—'
  const data = new Date(iso)
  if (Number.isNaN(data.getTime())) return iso
  return data.toLocaleString('pt-BR')
}

export function formatarDuracao(segundos?: number | null): string {
  if (segundos == null) return '—'
  if (segundos < 60) return `${segundos.toFixed(1)}s`
  const minutos = Math.floor(segundos / 60)
  return `${minutos}min ${Math.round(segundos % 60)}s`
}

export function percentual(parte: number, total: number): number {
  if (!total) return 0
  return Math.min(100, Math.round((parte / total) * 100))
}
