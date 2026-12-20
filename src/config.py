"""
Configurações do sistema de cruzamento de CNPJs
"""
import os
from typing import Any
from dotenv import load_dotenv
import yaml
from pathlib import Path

# Carregar variáveis de ambiente
load_dotenv()

# Caminhos base
BASE_DIR = Path(__file__).parent.parent

# Configurações do Banco de Dados
DB_CONFIG: dict[str, Any] = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', 3306)),
    'database': os.getenv('DB_DATABASE', 'cnpj_db'),
    'user': os.getenv('DB_USER', 'root'),
    'password': os.getenv('DB_PASSWORD', ''),
    'charset': 'utf8mb4',
    'use_unicode': True,
    'collation': 'utf8mb4_unicode_ci'
}

# Configurações da API
API_CONFIG: dict[str, Any] = {
    'token': os.getenv('API_TOKEN', ''),
    'base_url': os.getenv('API_BASE_URL', 'https://api.invertexto.com/v1/cnpj/'),
    'timeout': int(os.getenv('TIMEOUT_API', 30)),
    'max_retries': int(os.getenv('MAX_RETRIES', 3)),
    'delay_between_retries': float(os.getenv('DELAY_BETWEEN_RETRIES', 1)),
    # Ordem de tentativa das fontes externas: invertexto,brasilapi,receitaws
    'fontes': os.getenv('API_FONTES', 'invertexto'),
    'brasilapi_url': os.getenv('BRASILAPI_URL', 'https://brasilapi.com.br/api/cnpj/v1/'),
    'receitaws_url': os.getenv('RECEITAWS_URL', 'https://receitaws.com.br/v1/cnpj/'),
}

# Configurações do Sistema
SYSTEM_CONFIG: dict[str, Any] = {
    'input_folder': os.getenv('INPUT_FOLDER', 'input'),
    'output_folder': os.getenv('OUTPUT_FOLDER', 'output_cruzamento'),
    'log_level': os.getenv('LOG_LEVEL', 'INFO'),
    'batch_size': 100,
    'show_progress_every': 10,
    'update_interval': 2  # segundos
}

# Configurações de Processamento
PROCESSING_CONFIG: dict[str, Any] = {
    'cnpj_aliases': ['cnpj', 'cnpj_completo', 'cnpj_base', 'cnpj_num', 'documento'],
    'output_separator': ';',
    'output_encoding': 'utf-8',
    'quote_minimal': True
}

# Carregar configurações do YAML
def load_yaml_config():
    config_path = BASE_DIR / 'config.yaml'
    if config_path.exists():
        with open(config_path, 'r', encoding='utf-8') as f:
            return yaml.safe_load(f)
    return {}

# Carregar configurações
YAML_CONFIG = load_yaml_config()

# API: precedência env > config.yaml > default. O ambiente já foi lido em
# API_CONFIG; o YAML só preenche o que não veio de variáveis de ambiente.
_api_yaml = (YAML_CONFIG.get('api') or {}) if YAML_CONFIG else {}
if not os.getenv('TIMEOUT_API') and _api_yaml.get('timeout') is not None:
    API_CONFIG['timeout'] = int(_api_yaml['timeout'])
if not os.getenv('MAX_RETRIES') and _api_yaml.get('max_retries') is not None:
    API_CONFIG['max_retries'] = int(_api_yaml['max_retries'])
if not os.getenv('DELAY_BETWEEN_RETRIES') and _api_yaml.get('delay_between_retries') is not None:
    API_CONFIG['delay_between_retries'] = float(_api_yaml['delay_between_retries'])
if not os.getenv('API_FONTES') and _api_yaml.get('fontes') is not None:
    API_CONFIG['fontes'] = _api_yaml['fontes']

# Mapeamentos padrão (mantidos quando o YAML não traz a seção `mappings`)
SITUACAO_MAP = {
    '1': 'NULA', '2': 'ATIVA', '3': 'SUSPENSA', '4': 'INAPTA', '8': 'BAIXADA'
}

MOTIVO_MAP = {
    '00': "SEM MOTIVO", '01': "EXTINCAO POR ENCERRAMENTO LIQUIDACAO VOLUNTARIA",
    '02': "EXTINCAO POR ENCERRAMENTO FORCADA",
    '03': "EXTINCAO PELO ENCERRAMENTO DA LIQUIDACAO JUDICIAL",
    '04': "EXTINCAO POR INCORPORACAO",
    '05': "EXTINCAO POR FUSAO",
    '06': "EXTINCAO POR CISÃO",
    '07': "ENCERRAMENTO POR ENCERRAMENTO DE CUMPRIMENTO DE SENTENÇA JUDICIAL",
    '08': "EXTINCAO PELA CANCELAMENTO",
    '09': "OMISSA DE CONTRIBUICAO",
    '10': "BAIXA INICIADA EM PROCESSO ADMINISTRATIVO",
    '11': "BAIXA INICIADA POR DETERMINACAO DO RESPONSAVEL",
    '12': "BAIXA INICIADA POR SOLICITACAO DO EMPRESARIO"
}

# Atualizar configurações com YAML se disponível
if YAML_CONFIG:
    # Atualizar mapeamentos
    _mappings_yaml = YAML_CONFIG.get('mappings') or {}
    SITUACAO_MAP = _mappings_yaml.get('situacao') or SITUACAO_MAP
    MOTIVO_MAP = _mappings_yaml.get('motivo') or MOTIVO_MAP

    # Atualizar configurações de processamento
    if 'processing' in YAML_CONFIG:
        SYSTEM_CONFIG.update({
            'batch_size': YAML_CONFIG['processing'].get('batch_size', 100),
            'show_progress_every': YAML_CONFIG['processing'].get('show_progress_every', 10),
            'update_interval': YAML_CONFIG['processing'].get('update_interval_seconds', 2)
        })

    # Atualizar configurações de colunas
    if 'columns' in YAML_CONFIG:
        PROCESSING_CONFIG['cnpj_aliases'] = YAML_CONFIG['columns'].get('cnpj_aliases', PROCESSING_CONFIG['cnpj_aliases'])

# Configurações de colunas
COLUMN_CONFIG: dict[str, Any] = {
    # Colunas do banco de dados
    'db': {
        'situacao': 'situacao_cadastral',
        'motivo': 'motivo_situacao_cadastral'
    },

    # Colunas de resultado
    'output': {
        'db_status': 'Status_CNPJ_DB',
        'db_motivo': 'Motivo_Detalhado_DB',
        'api_status': 'Status_CNPJ_API',
        'api_razao': 'razao_social_API',
        'api_fantasia': 'nome_fantasia_API',
        'api_error': 'Erro_Consulta_API',
        'comparison_status': 'STATUS_CADASTRO_FINAL',
        'comparison_razao': 'RAZAO_SOCIAL_COMPARA'
    }
}

# Atualizar com YAML se disponível
if YAML_CONFIG and 'columns' in YAML_CONFIG:
    if 'output_columns' in YAML_CONFIG['columns']:
        COLUMN_CONFIG['output'].update(YAML_CONFIG['columns']['output_columns'])

# Exportar configurações
__all__ = [
    'DB_CONFIG', 'API_CONFIG', 'SYSTEM_CONFIG', 'PROCESSING_CONFIG',
    'SITUACAO_MAP', 'MOTIVO_MAP', 'COLUMN_CONFIG', 'YAML_CONFIG', 'BASE_DIR'
]
