"""Ambiente de execução das migrações Alembic.

A URL do banco é montada a partir de src.config (DB_HOST/DB_DATABASE/...),
respeitando o `.env`; não é necessário duplicar credenciais no alembic.ini.
"""
from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool
from sqlalchemy.engine import URL

from src.config import DB_CONFIG

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

url = URL.create(
    "mysql+mysqlconnector",
    username=DB_CONFIG["user"],
    password=DB_CONFIG["password"],
    host=DB_CONFIG["host"],
    port=DB_CONFIG["port"],
    database=DB_CONFIG["database"],
    query={"charset": DB_CONFIG.get("charset", "utf8mb4")},
)
config.set_main_option("sqlalchemy.url", url.render_as_string(hide_password=False))

# Sem modelos ORM: as migrações são escritas à mão (autogenerate desabilitado).
target_metadata = None


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
