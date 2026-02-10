import os
from .env_config import Config

def resolve_silver_source(table_name: str, file_pattern: str = None) -> str:
    """
    Retorna o URI (GCS) ou Path (Local) para leitura da camada Silver.
    Ex: 'gs://bucket/table/file.parquet' ou '/data/silver/table/file.parquet'
    """
    # Define extensão/padrão
    file_name = file_pattern if file_pattern else f"{table_name}.parquet"
    
    if Config.USE_BIGQUERY:
        if not Config.BUCKET_NAME_SILVER:
            raise ValueError("❌ Configuração GCS_BUCKET_NAME_SILVER ausente.")
        
        # Cloud Strategy: Assumindo estrutura gs://bucket/tabela/arquivo
        return f"gs://{Config.BUCKET_NAME_SILVER}/{table_name}/{file_name}" 
        
    else:
        # Local Strategy
        path_in_folder = os.path.join(Config.LOCAL_SILVER_PATH, table_name, file_name)
        path_in_root = os.path.join(Config.LOCAL_SILVER_PATH, file_name)
        
        # Prioriza estrutura de pastas, fallback para raiz
        if os.path.exists(path_in_folder):
            return path_in_folder
        if os.path.exists(path_in_root):
            return path_in_root
            
        # Retorna o padrão (folder) para fins de log de erro
        return path_in_folder
