"""Testes da geração de exports XLSX/PDF (api/exportacao.py)."""
import io

import pytest
from openpyxl import load_workbook

from api.exportacao import gerar_pdf, gerar_xlsx
from api.models import JobResponse, JobStatus

CSV = (
    "cnpj;Status_CNPJ_DB;Status_CNPJ_API;razao_social_API;STATUS_CADASTRO_FINAL\n"
    "11222333000181;ATIVA;ATIVA;EMPRESA A LTDA;COINCIDE\n"
    "34028316000103;ATIVA;BAIXADA;EMPRESA B LTDA;DIVERGENTE\n"
    "00000000000191;ATIVA;ERRO;EMPRESA C LTDA;ERRO NA CONSULTA\n"
)


@pytest.fixture
def csv_resultado(tmp_path) -> str:
    caminho = tmp_path / "resultado_CRUZAMENTO.csv"
    caminho.write_text(CSV, encoding="utf-8")
    return str(caminho)


@pytest.fixture
def job() -> JobResponse:
    return JobResponse(
        job_id="abc12345-0000-0000-0000-000000000000",
        status=JobStatus.done,
        arquivo="entrada.csv",
        tempo_segundos=1.5,
    )


def test_xlsx_tem_dados_e_resumo(csv_resultado, job):
    conteudo = gerar_xlsx(csv_resultado, job)
    assert conteudo.startswith(b"PK")

    wb = load_workbook(io.BytesIO(conteudo))
    assert wb.sheetnames == ["Resultado", "Resumo"]
    ws = wb["Resultado"]
    assert ws["A1"].value == "cnpj"
    assert ws.max_row == 4  # cabeçalho + 3 linhas
    assert wb["Resumo"]["A1"].value == "Job"


def test_pdf_resumido_e_gerado(csv_resultado, job):
    conteudo = gerar_pdf(csv_resultado, job)
    assert conteudo.startswith(b"%PDF")
    assert len(conteudo) > 1000
