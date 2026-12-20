"""Schema inicial (baseline do database/schema.sql)

Revision ID: 0001
Revises:
Create Date: 2026-12-19
"""
from alembic import op
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "empresas",
        sa.Column("cnpj_basico", sa.String(8), nullable=False),
        sa.Column("razao_social", sa.String(150), nullable=True),
        sa.Column("nat_juridica", sa.String(4), nullable=True),
        sa.Column("qualif_resp", sa.String(2), nullable=True),
        sa.Column("cap_social", sa.DECIMAL(18, 2), nullable=True),
        sa.Column("porte", sa.String(2), nullable=True),
        sa.Column("ente_fed_resp", sa.String(1), nullable=True),
        sa.Column("data_inicio_atividade", sa.Date(), nullable=True),
        sa.Column("situacao_cadastral", sa.String(2), nullable=True),
        sa.PrimaryKeyConstraint("cnpj_basico"),
    )
    op.create_index("idx_situacao", "empresas", ["situacao_cadastral"])

    op.create_table(
        "estabelecimentos",
        sa.Column("cnpj_basico", sa.String(8), nullable=False),
        sa.Column("cnpj_ordem", sa.String(4), nullable=False),
        sa.Column("cnpj_dv", sa.String(2), nullable=False),
        sa.Column("identificador_matriz_filial", sa.String(1), nullable=True),
        sa.Column("nome_fantasia", sa.String(55), nullable=True),
        sa.Column("situacao_cadastral", sa.String(2), nullable=True),
        sa.Column("motivo_situacao_cadastral", sa.String(2), nullable=True),
        sa.Column("data_situacao_cadastral", sa.Date(), nullable=True),
        sa.Column("codigo_municipio", sa.String(4), nullable=True),
        sa.Column("uf", sa.String(2), nullable=True),
        sa.Column("cnae_fiscal_principal", sa.String(7), nullable=True),
        sa.Column("cnae_fiscal_secundaria", sa.Text(), nullable=True),
        sa.Column("logradouro", sa.String(60), nullable=True),
        sa.Column("numero", sa.String(10), nullable=True),
        sa.Column("complemento", sa.String(60), nullable=True),
        sa.Column("bairro", sa.String(60), nullable=True),
        sa.Column("cep", sa.String(8), nullable=True),
        sa.Column("ddd_1", sa.String(4), nullable=True),
        sa.Column("telefone_1", sa.String(9), nullable=True),
        sa.Column("ddd_2", sa.String(4), nullable=True),
        sa.Column("telefone_2", sa.String(9), nullable=True),
        sa.Column("correio_eletronico", sa.String(115), nullable=True),
        sa.Column("indicador_mei", sa.String(1), nullable=True),
        sa.PrimaryKeyConstraint("cnpj_basico", "cnpj_ordem", "cnpj_dv"),
        sa.ForeignKeyConstraint(
            ["cnpj_basico"], ["empresas.cnpj_basico"], ondelete="CASCADE"
        ),
    )
    op.create_index("idx_uf", "estabelecimentos", ["uf"])
    op.create_index("idx_situacao", "estabelecimentos", ["situacao_cadastral"])
    op.create_index("idx_municipio", "estabelecimentos", ["codigo_municipio"])
    op.create_index(
        "idx_estabelecimentos_situacao_motivo",
        "estabelecimentos",
        ["situacao_cadastral", "motivo_situacao_cadastral"],
    )
    op.create_index(
        "idx_estabelecimentos_uf_municipio",
        "estabelecimentos",
        ["uf", "codigo_municipio"],
    )

    op.create_table(
        "natureza_juridica_descricoes",
        sa.Column("codigo", sa.String(4), nullable=False),
        sa.Column("descricao", sa.String(150), nullable=True),
        sa.PrimaryKeyConstraint("codigo"),
    )
    op.create_table(
        "qualificacao_responsavel_descricoes",
        sa.Column("codigo", sa.String(2), nullable=False),
        sa.Column("descricao", sa.String(150), nullable=True),
        sa.PrimaryKeyConstraint("codigo"),
    )
    op.create_table(
        "cnae_descricoes",
        sa.Column("codigo", sa.String(7), nullable=False),
        sa.Column("descricao", sa.String(150), nullable=True),
        sa.PrimaryKeyConstraint("codigo"),
    )
    op.create_table(
        "municipios",
        sa.Column("codigo", sa.String(4), nullable=False),
        sa.Column("descricao", sa.String(100), nullable=True),
        sa.PrimaryKeyConstraint("codigo"),
    )

    op.execute(
        """
        CREATE VIEW vw_cnpj_completo AS
        SELECT
            CONCAT(e.cnpj_basico, est.cnpj_ordem, est.cnpj_dv) AS cnpj_completo,
            e.razao_social,
            est.nome_fantasia,
            CASE est.situacao_cadastral
                WHEN '1' THEN 'NULA'
                WHEN '2' THEN 'ATIVA'
                WHEN '3' THEN 'SUSPENSA'
                WHEN '4' THEN 'INAPTA'
                WHEN '8' THEN 'BAIXADA'
                ELSE 'DESCONHECIDA'
            END AS situacao_descricao,
            est.situacao_cadastral,
            est.motivo_situacao_cadastral,
            est.uf,
            m.descricao AS municipio,
            est.cnae_fiscal_principal,
            cnae.descricao AS cnae_descricao,
            est.data_situacao_cadastral
        FROM empresas e
        JOIN estabelecimentos est ON e.cnpj_basico = est.cnpj_basico
        LEFT JOIN municipios m ON est.codigo_municipio = m.codigo
        LEFT JOIN cnae_descricoes cnae ON est.cnae_fiscal_principal = cnae.codigo
        """
    )


def downgrade() -> None:
    op.execute("DROP VIEW IF EXISTS vw_cnpj_completo")
    op.drop_table("municipios")
    op.drop_table("cnae_descricoes")
    op.drop_table("qualificacao_responsavel_descricoes")
    op.drop_table("natureza_juridica_descricoes")
    op.drop_index("idx_estabelecimentos_uf_municipio", table_name="estabelecimentos")
    op.drop_index("idx_estabelecimentos_situacao_motivo", table_name="estabelecimentos")
    op.drop_index("idx_municipio", table_name="estabelecimentos")
    op.drop_index("idx_situacao", table_name="estabelecimentos")
    op.drop_index("idx_uf", table_name="estabelecimentos")
    op.drop_table("estabelecimentos")
    op.drop_index("idx_situacao", table_name="empresas")
    op.drop_table("empresas")
