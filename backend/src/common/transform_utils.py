import os
import glob
import logging
import pandas as pd
from pathlib import Path
from common.env_config import Config

logger = logging.getLogger("common.utils")

def get_bronze_files(input_file_pattern: str) -> list[str]:
    """
    Lista os arquivos de entrada (Bronze) Local ou Cloud baseada no padrão fornecido.
    """
    if Config.USE_BIGQUERY:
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
        bronze_dir = os.path.join(Config.BASE_DIR, "data", "data_bronze")
        search_path = os.path.join(bronze_dir, input_file_pattern)
        files = glob.glob(search_path)
        return sorted(files)

def save_silver_chunk(df: pd.DataFrame, entity_name: str, file_name: str):
    """
    Salva o chunk transformado na camada Silver (Parquet).
    """
    if Config.USE_BIGQUERY:
        # Salva no GCS
        bucket = Config.BUCKET_NAME_SILVER
        path = f"gs://{bucket}/{entity_name}/{file_name}"
        
        df.to_parquet(path, index=False, compression='snappy')
        logger.info(f"☁️  GCS Salvo: {path}")
    else:
        # Salva Local
        local_dir = os.path.join(Config.LOCAL_SILVER_PATH, entity_name)
        os.makedirs(local_dir, exist_ok=True)
        
        path = os.path.join(local_dir, file_name)
        df.to_parquet(path, index=False, compression='snappy')
        logger.info(f"💾 Local Salvo: {path}")