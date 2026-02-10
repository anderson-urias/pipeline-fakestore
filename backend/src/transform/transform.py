import sys
import os
import logging
import pandas as pd
from pathlib import Path
import glob

# --- CONFIG START ---
sys.path.insert(0, str(Path(__file__).parent.parent))

# Logger
try:
    from common.logger_config import setup_logger
    logger = setup_logger("pipeline.transform")
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("transform")

# Common Imports
from common.env_config import Config
# --- CONFIG END ---

# --- PARÂMETROS TEMPLATE ---
ENTITY_NAME = "entidade_exemplo" # Nome da entidade (tabela)
INPUT_FILE_PATTERN = "entidade_exemplo_part_*.jsonl" # Padrão dos arquivos Bronze
CHUNK_SIZE = 5000 # Tamanho do lote de processamento

def get_bronze_files() -> list[str]:
    """
    Lista os arquivos de entrada (Bronze) Local ou Cloud.
    """
    if Config.USE_BIGQUERY:
        # Modo Cloud (GCS)
        # Requer biblioteca gcsfs que já adicionamos ao requirements
        import gcsfs
        try:
            fs = gcsfs.GCSFileSystem(project=Config.PROJECT_ID)
            bucket = Config.BUCKET_NAME_SILVER 
            # Assumindo que Extract salvou na raiz ou pasta especifica. 
            # Ajuste o path abaixo conforme sua estrutura de bronze no bucket.
            path_pattern = f"gs://{bucket}/{INPUT_FILE_PATTERN}"
            
            files = fs.glob(path_pattern)
            return [f"gs://{f}" for f in files] # Garante protocolo gs://
        except Exception as e:
            logger.error(f"❌ Erro ao listar arquivos no GCS: {e}")
            return []
    else:
        # Modo Local
        # Bronze fica em: data/data_bronze/
        bronze_dir = os.path.join(Config.BASE_DIR, "data", "data_bronze")
        search_path = os.path.join(bronze_dir, INPUT_FILE_PATTERN)
        files = glob.glob(search_path)
        return sorted(files)

def transform_chunk(df_chunk: pd.DataFrame) -> pd.DataFrame:
    """
    Centraliza as Regras de Negócio de Transformação.
    Recebe um DataFrame cru (Bronze) e retorna tratado (Silver).
    """
    # 1. Tipagem
    # df_chunk['data'] = pd.to_datetime(df_chunk['data'])
    
    # 2. Limpeza
    # df_chunk.dropna(subset=['id'], inplace=True)
    
    # 3. Enriquecimento
    df_chunk['processed_at'] = pd.Timestamp.now()
    
    return df_chunk

def save_silver_chunk(df: pd.DataFrame, file_name: str):
    """
    Salva o chunk transformado na camada Silver (Parquet).
    """
    if Config.USE_BIGQUERY:
        # Salva no GCS: gs://bucket/entidade/arquivo.parquet
        bucket = Config.BUCKET_NAME_SILVER
        path = f"gs://{bucket}/{ENTITY_NAME}/{file_name}"
        
        # Pandas com gcsfs salva direto
        df.to_parquet(path, index=False, compression='snappy')
        logger.info(f"☁️  GCS Salvo: {path}")
    else:
        # Salva Local: data/data_silver/entidade/arquivo.parquet
        local_dir = os.path.join(Config.LOCAL_SILVER_PATH, ENTITY_NAME)
        os.makedirs(local_dir, exist_ok=True)
        
        path = os.path.join(local_dir, file_name)
        df.to_parquet(path, index=False, compression='snappy')
        logger.info(f"💾 Local Salvo: {path}")

def main():
    logger.info("="*60)
    logger.info(f"🔨 INICIANDO TRANSFORM: {ENTITY_NAME}")
    
    files = get_bronze_files()
    
    if not files:
        logger.warning(f"⚠️  Nenhum arquivo encontrado para o padrão: {INPUT_FILE_PATTERN}")
        logger.warning("   Verifique se o Extract rodou corretamente.")
        return

    total_rows = 0
    
    for file_path in files:
        logger.info(f"📖 Processando arquivo: {file_path}")
        
        try:
            # Leitura em Chunks para otimizar memória
            chunks = pd.read_json(file_path, lines=True, chunksize=CHUNK_SIZE)
            
            for i, chunk in enumerate(chunks):
                # 1. Transformar
                df_silver = transform_chunk(chunk)
                
                # 2. Definir nome de saída único
                # Ex: entidade_part_001_silver_chunk_0.parquet
                base_name = Path(file_path).stem # remove extensão
                out_name = f"{base_name}_silver_c{i}.parquet"
                
                # 3. Salvar
                save_silver_chunk(df_silver, out_name)
                total_rows += len(df_silver)
                
        except Exception as e:
            logger.error(f"❌ Erro ao processar {file_path}: {e}")
            # Em prod, decidir se 'continue' ou 'break'
            continue

    logger.info(f"🎉 Sucesso! Total registros processados: {total_rows}")
    logger.info("="*60)

if __name__ == "__main__":
    main()
