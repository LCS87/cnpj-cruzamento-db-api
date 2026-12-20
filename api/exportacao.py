"""
Geração de exports dos resultados de um job: XLSX formatado (dados completos)
e PDF resumido (estatísticas + primeiras divergências).
"""
import io
import logging
from datetime import datetime
from typing import Any

import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from api.models import JobResponse

logger = logging.getLogger(__name__)

COLUNA_STATUS = "STATUS_CADASTRO_FINAL"
COLUNA_RAZAO_API = "razao_social_API"
COLUNA_STATUS_DB = "Status_CNPJ_DB"
COLUNA_STATUS_API = "Status_CNPJ_API"

_CORES_STATUS = {
    "COINCIDE": "C6EFCE",
    "DIVERGENTE": "FFEB9C",
    "ERRO NA CONSULTA": "FFC7CE",
}


def _ler_resultado(caminho_csv: str) -> pd.DataFrame:
    """Lê o CSV de saída do cruzamento (separador ';', UTF-8)."""
    return pd.read_csv(caminho_csv, sep=";", dtype=str, encoding="utf-8").fillna("")


def _contagens(df: pd.DataFrame) -> dict[str, int]:
    if COLUNA_STATUS not in df.columns:
        return {}
    return {str(k): int(v) for k, v in df[COLUNA_STATUS].value_counts().items()}


def _coluna_cnpj(df: pd.DataFrame) -> str | None:
    for coluna in df.columns:
        if "cnpj" in coluna.lower():
            return coluna
    return None


def _truncar(valor: Any, limite: int) -> str:
    texto = str(valor)
    return texto if len(texto) <= limite else texto[: limite - 1] + "…"


# ---------------------------------------------------------------------------
# XLSX
# ---------------------------------------------------------------------------
def gerar_xlsx(caminho_csv: str, job: JobResponse) -> bytes:
    """Planilha com os dados completos (aba Resultado) e um resumo do job."""
    df = _ler_resultado(caminho_csv)
    wb = Workbook()
    ws = wb.active
    ws.title = "Resultado"

    ws.append(list(df.columns))
    for celula in ws[1]:
        celula.font = Font(bold=True, color="FFFFFF")
        celula.fill = PatternFill("solid", fgColor="1F4E3D")
        celula.alignment = Alignment(horizontal="center")

    for linha in df.itertuples(index=False):
        ws.append([str(valor) for valor in linha])

    ws.freeze_panes = "A2"
    if ws.max_row > 1:
        ws.auto_filter.ref = ws.dimensions

    for indice, coluna in enumerate(df.columns, start=1):
        amostra = [len(str(coluna))] + [len(str(v)) for v in df[coluna].head(200)]
        ws.column_dimensions[get_column_letter(indice)].width = min(max(10, max(amostra) + 2), 60)

    if COLUNA_STATUS in df.columns:
        coluna_status = list(df.columns).index(COLUNA_STATUS) + 1
        for numero_linha in range(2, ws.max_row + 1):
            conteudo_status = str(ws.cell(numero_linha, coluna_status).value or "").upper()
            cor = _CORES_STATUS.get(conteudo_status)
            if cor:
                ws.cell(numero_linha, coluna_status).fill = PatternFill("solid", fgColor=cor)

    resumo = wb.create_sheet("Resumo")
    resumo.append(["Job", job.job_id])
    resumo.append(["Arquivo", job.arquivo or ""])
    resumo.append(["Status", job.status.value])
    resumo.append(["Linhas", len(df)])
    resumo.append(["Tempo (s)", job.tempo_segundos if job.tempo_segundos is not None else ""])
    resumo.append([])
    resumo.append(["Resultado", "Quantidade"])
    for celula in resumo[7]:
        celula.font = Font(bold=True)
    for chave, quantidade in _contagens(df).items():
        resumo.append([chave, quantidade])
    resumo.column_dimensions["A"].width = 28
    resumo.column_dimensions["B"].width = 50

    buffer = io.BytesIO()
    wb.save(buffer)
    return buffer.getvalue()


# ---------------------------------------------------------------------------
# PDF
# ---------------------------------------------------------------------------
def _estilo_tabela(cor_cabecalho: str = "#1F4E3D") -> TableStyle:
    return TableStyle(
        [
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor(cor_cabecalho)),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, -1), 7.5),
            ("GRID", (0, 0), (-1, -1), 0.25, colors.HexColor("#BBBBBB")),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F3F7F5")]),
        ]
    )


def gerar_pdf(caminho_csv: str, job: JobResponse) -> bytes:
    """Relatório resumido: identificação do job, contagens e divergências."""
    df = _ler_resultado(caminho_csv)
    contagens = _contagens(df)

    buffer = io.BytesIO()
    doc = SimpleDocTemplate(
        buffer,
        pagesize=A4,
        leftMargin=15 * mm,
        rightMargin=15 * mm,
        topMargin=15 * mm,
        bottomMargin=15 * mm,
        title=f"Relatório de cruzamento {job.job_id[:8]}",
    )
    estilos = getSampleStyleSheet()
    elementos: list[Any] = [
        Paragraph("Relatório de Cruzamento de CNPJ", estilos["Title"]),
        Spacer(1, 4 * mm),
    ]

    info = [
        ["Job", job.job_id],
        ["Arquivo", job.arquivo or "—"],
        ["Linhas", str(len(df))],
        ["Gerado em", datetime.now().strftime("%d/%m/%Y %H:%M")],
    ]
    tabela_info = Table(info, colWidths=[28 * mm, 152 * mm])
    tabela_info.setStyle(
        TableStyle(
            [
                ("FONTSIZE", (0, 0), (-1, -1), 8.5),
                ("FONTNAME", (0, 0), (0, -1), "Helvetica-Bold"),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
            ]
        )
    )
    elementos += [tabela_info, Spacer(1, 5 * mm)]

    if contagens:
        elementos.append(Paragraph("Resumo dos resultados", estilos["Heading2"]))
        dados = [["Resultado", "Quantidade"]] + [[k, str(v)] for k, v in contagens.items()]
        tabela = Table(dados, colWidths=[120 * mm, 60 * mm])
        tabela.setStyle(_estilo_tabela())
        elementos += [tabela, Spacer(1, 5 * mm)]

    if COLUNA_STATUS in df.columns:
        divergentes = df[df[COLUNA_STATUS].str.upper() == "DIVERGENTE"]
        if len(divergentes):
            coluna_cnpj = _coluna_cnpj(divergentes)
            colunas = [
                c
                for c in [coluna_cnpj, COLUNA_STATUS_DB, COLUNA_STATUS_API, COLUNA_RAZAO_API]
                if c and c in divergentes.columns
            ]
            amostra = divergentes[colunas].head(30)
            dados = [colunas] + [
                [_truncar(valor, 42) for valor in linha]
                for linha in amostra.itertuples(index=False)
            ]
            largura = 180 * mm / max(1, len(colunas))
            tabela = Table(dados, colWidths=[largura] * len(colunas), repeatRows=1)
            tabela.setStyle(_estilo_tabela("#8A5A00"))
            elementos += [
                Paragraph(
                    f"Divergências (primeiras {len(amostra)} de {len(divergentes)})",
                    estilos["Heading2"],
                ),
                tabela,
            ]

    doc.build(elementos)
    return buffer.getvalue()
