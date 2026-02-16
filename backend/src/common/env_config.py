import os
import sys
from pathlib import Path
import dotenv

# Identifica a raiz do projeto (assumindo src/common/env_config.py -> sobe 3 niveis)
ROOT_DIR = Path(__file__).parent.parent.parent.parent
sys.path.insert(0, str(Path(__file__).parent.parent))

# Carrega .env
dotenv.load_dotenv(ROOT_DIR / '.env')

class Config:
    # GCP Constants
    PROJECT_ID = os.getenv("GCP_PROJECT_ID")
    DATASET_ID = os.getenv("GCP_DATASET_ID_GOLD", "gold_analytics")
    BUCKET_NAME_BRONZE = os.getenv("GCS_BUCKET_NAME_BRONZE")
    BUCKET_NAME_SILVER = os.getenv("GCS_BUCKET_NAME_SILVER")
    BUCKET_NAME_GOLD = os.getenv("GCS_BUCKET_NAME_GOLD")
    
    # Feature Flags
    USE_BIGQUERY = os.getenv("USE_BIGQUERY", "false").lower() == "true"
    
    # Paths
    BASE_DIR = ROOT_DIR
    LOCAL_BRONZE_PATH = os.path.join(ROOT_DIR, "data", "data_bronze")
    LOCAL_SILVER_PATH = os.path.join(ROOT_DIR, "data", "data_silver")
    LOCAL_GOLD_PATH = os.path.join(ROOT_DIR, "data", "data_gold")

    @classmethod
    def get_bq_table_ref(cls, table_name):
        return f"{cls.PROJECT_ID}.{cls.DATASET_ID}.{table_name}"
