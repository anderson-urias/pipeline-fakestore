import sys
import os
import requests
import time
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
from common.fazer_requisicao_com_retry import fazer_requisicao_com_retry
from common.salvar_no_disco import salvar_no_disco
from common.salvar_no_gcs import salvar_no_gcs
from common.obtem_token_api import obtem_token_api

# --- CONFIG END ---

# --- CONSTANTES ---
# Exemplo de configuração de API (Ajuste conforme necessidade)
API_URL_BASE = os.getenv("API_URL_BASE")
API_TOKEN = os.getenv("API_TOKEN_SOURCE")

# Parâmetros de Extração
BATCH_SIZE = 1000        # Quantos itens por arquivo salvo
MAX_RETRIES = 3         # Retentativas para API
TIMEOUT_SECONDS = 10    # Timeout da requisição
PAUSE_BETWEEN_REQ = 0.5 # Pause para respeitar Rate Limit

# Nomenclatura de Saída
DATA_DIR_BRONZE = os.path.join(Config.BASE_DIR, "data", "data_bronze")
OUTPUT_FILENAME_PATTERN = "produtos_parte_{:03d}.jsonl" 

# Credenciais de Autenticação
API_USERNAME = os.getenv("API_USERNAME")
API_PASSWORD = os.getenv("API_PASSWORD")


def extrair_produtos_api() -> Generator[Dict[str, Any], None, None]:
    """
    Função geradora que itera sobre a API (paginação) e devolve um item por vez.
    Adapte a lógica de 'while has_more' ou 'for page in ...' conforme a API.
    """
    
    logger.info("📡 Iniciando extração de dados da API...")
    
    url = f"{API_URL_BASE}/products"
    
    token = obtem_token_api(API_URL_BASE, timeout=TIMEOUT_SECONDS, max_retries=MAX_RETRIES, params="", headers={"username": API_USERNAME, "password": API_PASSWORD})
    if not token:
        logger.error("❌ Não foi possível obter token de autenticação. Abortando extração.")
        return

    # Usa função resiliente do common
    data = fazer_requisicao_com_retry(url, timeout=TIMEOUT_SECONDS, max_retries=MAX_RETRIES, headers={"Authorization": f"Bearer {token}"}, params="")

    yield from data

def salvar_dados(buffer: List[Dict], particao: int):
    """
    Roteia o salvamento para Disco ou GCS baseando-se na Config.
    """
    if not buffer:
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
            dados=buffer, 
            numero_lote=particao, 
            output_filename_pattern=OUTPUT_FILENAME_PATTERN, 
            gcs_bucket_name=bucket,
            data_dir_bronze=DATA_DIR_BRONZE # Usado como fallback ou metadado
        )
    else:
        # Modo Local -> Disco
        salvar_no_disco(
            dados=buffer,
            numero_lote=particao,
            output_filename_pattern=OUTPUT_FILENAME_PATTERN,
            data_dir_bronze=DATA_DIR_BRONZE,
            arquivo_unico=False
        )

def main():
    logger.info("="*60)
    logger.info("🚀 INICIANDO PIPELINE DE EXTRAÇÃO")
    
    buffer = []
    particao = 1
    total_items = 0
    
    try:
        # Itera sobre o gerador (Lazy Loading)
        for item in extrair_produtos_api():
            buffer.append(item)
            
            # Quando buffer enche, salva o lote
            if len(buffer) >= BATCH_SIZE:
                salvar_dados(buffer, particao)
                total_items += len(buffer)
                buffer = [] # Limpa buffer
                particao += 1
        
        # Salva o restante (se sobrou algo no buffer)
        if buffer:
            salvar_dados(buffer, particao)
            total_items += len(buffer)
            
        logger.info(f"🏁 Extração finalizada. Total de itens extraídos: {total_items}")
            
    except Exception as e:
        logger.exception("❌ Erro fatal durante a extração.")
        sys.exit(1)
        
    logger.info("="*60)

if __name__ == "__main__":
    main()
