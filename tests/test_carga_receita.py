"""Testes da carga dos microdados da Receita (cnpj_cruzamento/carga.py), sem MySQL."""
from cnpj_cruzamento import carga


def test_lotes_csv_decodifica_latin1(tmp_path):
    arquivo = tmp_path / "K.EMPRECSV"
    arquivo.write_bytes("00000001;AÇÃO LTDA;2062;49;1000,50;01;\n".encode("latin-1"))

    df = next(carga._lotes_csv(arquivo, 100))
    assert df.shape[0] == 1
    assert df.row(0)[1] == "AÇÃO LTDA"


def test_conversao_de_data_e_decimal():
    assert carga._data_aaaammdd("20240131") == "2024-01-31"
    assert carga._data_aaaammdd("") is None
    assert carga._data_aaaammdd("2024") is None
    assert carga._decimal("1.234.567,89") == 1234567.89
    assert carga._decimal("1234.56") == 1234.56
    assert carga._decimal("") is None
    assert carga._decimal("abc") is None


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def executemany(self, sql, registros):
        self.conn.execucoes.append((sql, list(registros)))

    def execute(self, sql, params=None):
        self.conn.comandos.append(sql)

    def close(self):
        pass


class FakeConn:
    def __init__(self):
        self.execucoes = []
        self.comandos = []
        self.commits = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1


def test_carregar_pasta_empresas(tmp_path):
    arquivo = tmp_path / "K3241.K03200Y0.D40510.EMPRECSV"
    arquivo.write_bytes(
        "00000001;AÇÃO LTDA;2062;49;1000,50;01;\n"
        "00000002;EMPRESA B;2062;49;0,00;01;1\n".encode("latin-1")
    )
    conn = FakeConn()

    totais = carga.carregar_pasta(conn, tmp_path, tamanho_lote=100)

    assert totais == {"empresas": 2}
    sql, registros = conn.execucoes[0]
    assert sql.startswith("INSERT INTO empresas")
    assert registros[0][0] == "00000001"
    assert registros[0][1] == "AÇÃO LTDA"
    assert registros[0][4] == 1000.5
    assert conn.commits == 1


def test_truncar_desabilita_fk(tmp_path):
    (tmp_path / "K.MUNICCSV").write_bytes("1100;MUNICIPIO X\n".encode("latin-1"))
    conn = FakeConn()

    carga.carregar_pasta(conn, tmp_path, truncar=True, tamanho_lote=10)

    assert "SET FOREIGN_KEY_CHECKS=0" in conn.comandos
    assert any(c.startswith("TRUNCATE TABLE municipios") for c in conn.comandos)
    assert "SET FOREIGN_KEY_CHECKS=1" in conn.comandos


def test_arquivos_desconhecidos_sao_ignorados(tmp_path):
    (tmp_path / "leiame.txt").write_text("nada", encoding="utf-8")
    conn = FakeConn()
    assert carga.carregar_pasta(conn, tmp_path) == {}
