import os
import glob
import logging
import pandas as pd
from pathlib import Path
from common.env_config import Config

logger = logging.getLogger("common.utils")

def get_silver_files(input_file_pattern: str) -> list[str]:
    """
    Lista os arquivos de entrada (Silver) Local ou Cloud baseada no padrão fornecido.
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
        silver_dir = os.path.join(Config.BASE_DIR, "data", "data_silver")
        search_path = os.path.join(silver_dir, input_file_pattern)
        files = glob.glob(search_path)
        return sorted(files)