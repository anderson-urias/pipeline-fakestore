import sys
import os
import logging
from pathlib import Path
from typing import Generator, List, Dict, Any

# --- CONFIG START ---
# Ajuste de path para imports do common
sys.path.insert(0, str(Path(__file__).parent.parent))

try:
    from common.logger_config import setup_logger
    logger = setup_logger("pipeline.extract")
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("extract")

# Imports do Common
from common.env_config import Config
from common.extract_utils import (
    fazer_requisicao_com_retry,
    salvar_no_disco,
    salvar_no_gcs,
    limpa_diretorio_bronze
)

# --- CONFIG END ---

# --- CONSTANTES ---
# Exemplo de configuração de API (Ajuste conforme necessidade)
API_URL_COTACAO = os.getenv("API_URL_COTACAO")

# Parâmetros de Extração
MAX_RETRIES = 3         # Retentativas para API
TIMEOUT_SECONDS = 10    # Timeout da requisição
PAUSE_BETWEEN_REQ = 0.5 # Pause para respeitar Rate Limit

# Nomenclatura de Saída
DATA_DIR_BRONZE = os.path.join(Config.BASE_DIR, "data", "data_bronze")
OUTPUT_FILENAME = "cotacao_dolar_real.jsonl" 

# Credenciais de Autenticação
API_USERNAME = os.getenv("API_USERNAME")
API_PASSWORD = os.getenv("API_PASSWORD")


def extrair_cotacao_dolar_real_api() -> Generator[Dict[str, Any], None, None]:
    """
    Função geradora que itera sobre a API (paginação) e devolve um item por vez.
    Adapte a lógica de 'while has_more' ou 'for page in ...' conforme a API.
    """
    
    logger.info("📡 Iniciando extração de dados da API...")

    # Usa função resiliente do common
    data = fazer_requisicao_com_retry(API_URL_COTACAO, timeout=TIMEOUT_SECONDS, max_retries=MAX_RETRIES, headers="", params="")

    return data

def salvar_dados(dados: List[Dict]):
    """
    Roteia o salvamento para Disco ou GCS baseando-se na Config.
    """
    if not dados:
        return

    # Se estiver usando BigQuery (modo Cloud), salva no GCS.
    # Se não, salva local (modo Dev/Local).
    # *Nota: Config.USE_BIGQUERY pode ser usado como proxy para 'Ambiente Cloud' 
    # ou podemos criar uma flag especifica USE_CLOUD_STORAGE se preferir.
    
    if Config.USE_BIGQUERY: 
        # Modo Cloud -> GCS
        if not Config.BUCKET_NAME_SILVER:
            # Atenção: Geralmente Bronze tem seu próprio bucket ou pasta, 
            # aqui estou usando o bucket configurado no env, ajuste se tiver um bucket_bronze separado.
            # Se for o mesmo bucket com pastas diferentes:
            bucket = Config.BUCKET_NAME_SILVER 
            # Mas o script salvar_no_gcs espera o nome do bucket.
        else:
            bucket = Config.BUCKET_NAME_SILVER

        # O script original 'salvar_no_gcs' já faz o upload
        salvar_no_gcs(
            dados=dados, 
            output_filename_pattern=OUTPUT_FILENAME, 
            gcs_bucket_name=bucket,
            data_dir_bronze=DATA_DIR_BRONZE, # Usado como fallback ou metadado
            numero_lote=1
        )
    else:
        # Modo Local -> Disco
        salvar_no_disco(
            dados=dados,
            output_filename_pattern=OUTPUT_FILENAME,
            data_dir_bronze=DATA_DIR_BRONZE,
            numero_lote=1,
            arquivo_unico=True
        )

def main():
    logger.info("="*60)
    logger.info("🚀 INICIANDO PIPELINE DE EXTRAÇÃO")
    total_items = 0
    limpa_diretorio_bronze("cotacao_dolar_real", DATA_DIR_BRONZE)
    try:
        # Itera sobre o gerador (Lazy Loading)
        dados = extrair_cotacao_dolar_real_api()
        if dados:
            salvar_dados(dados)
            total_items += len(dados)
            
        logger.info(f"🏁 Extração finalizada. Total de itens extraídos: {total_items}")
            
    except Exception as e:
        logger.exception("❌ Erro fatal durante a extração.")
        sys.exit(1)
        
    logger.info("="*60)

if __name__ == "__main__":
    main()
