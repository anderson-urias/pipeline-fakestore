import os
import glob
import logging
import pandas as pd
from pathlib import Path
from common.env_config import Config
from common.logger_config import setup_logger

logger = setup_logger("pipeline.common.utils")

def setup_duckdb_gcs(con):
    """
    Configura a extensão httpfs e autenticação para acessar GCS via DuckDB.
    """
    try:
        con.execute("INSTALL httpfs;")
        con.execute("LOAD httpfs;")
        
        # Configurar para usar o endpoint do Google Cloud Storage
        con.execute("SET s3_endpoint='storage.googleapis.com';")
        
        # Opção 1: Usar Credenciais HMAC (Recomendado para DuckDB + GCS)
        # Certifique-se que estas variáveis estão no seu .env ou Config
        key_id = os.getenv("GCP_ACCESS_KEY_ID") 
        secret = os.getenv("GCP_SECRET_ACCESS_KEY")
        
        if key_id and secret:
            con.execute(f"SET s3_access_key_id='{key_id}';")
            con.execute(f"SET s3_secret_access_key='{secret}';")
        else:
            # Opção 2: Tentar autenticação padrão (pode ser instável dependendo do ambiente)
            logger.warning("⚠️ Credenciais HMAC não encontradas. Tentando autenticação padrão...")
            pass
            
        logger.info("☁️  Extensão httpfs carregada e configurada para GCS.")
    except Exception as e:
        logger.error(f"❌ Falha ao configurar DuckDB para GCS: {e}")
        raise

def limpa_diretorio_gold(entity_name: str):
    """
    Limpa os arquivos da camada Gold para a entidade específica.
    """
    logger.info(f"Tentando limpar diretório para: {entity_name}")
    if Config.AMBIENTE_PROD:
        # Modo Cloud (GCS)
        import gcsfs
        try:
            fs = gcsfs.GCSFileSystem(project=Config.PROJECT_ID)
            bucket = Config.BUCKET_NAME_GOLD
            path_pattern = f"gs://{bucket}/{entity_name}/*.parquet"
            
            files = fs.glob(path_pattern)
            for file in files:
                fs.rm(file)
                logger.info(f"🗑️  Arquivo removido do GCS: {file}")
        except Exception as e:
            logger.error(f"❌ Erro ao limpar arquivos no GCS: {e}")
    else:
        # Modo Local
        gold_dir = os.path.join(Config.BASE_DIR, "data", "data_gold")
        if os.path.exists(gold_dir):
            files = glob.glob(os.path.join(gold_dir, f"{entity_name}*.parquet"))
            if files:
                print(f"Arquivos encontrados para limpeza: {files}")
                for file in files:
                    os.remove(file)
                    logger.info(f"🗑️  Arquivo removido: {file}")
            else:
                logger.info(f"🧹 Nenhum arquivo encontrado para limpeza em: {gold_dir} com padrão {entity_name}*.parquet")

def get_silver_files(input_file_pattern: str) -> list[str]:
    """
    Lista os arquivos de entrada (Silver) Local ou Cloud baseada no padrão fornecido.
    """
    if Config.AMBIENTE_PROD:
        # Modo Cloud (GCS)
        import gcsfs
        try:
            fs = gcsfs.GCSFileSystem(project=Config.PROJECT_ID)
            bucket = Config.BUCKET_NAME_SILVER 
            # Assumindo estrutura padrão
            path_pattern = f"gs://{bucket}/{input_file_pattern}"
            
            files = fs.glob(path_pattern)
            return [f"gs://{f}" for f in files]
        except Exception as e:
            logger.error(f"❌ Erro ao listar arquivos no GCS: {e}")
            return []
    else:
        # Modo Local
        silver_dir = os.path.join(Config.BASE_DIR, "data", "data_silver")
        search_path = os.path.join(silver_dir, input_file_pattern)
        files = glob.glob(search_path)
        return sorted(files)