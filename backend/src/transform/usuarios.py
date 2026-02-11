import sys
import logging
import pandas as pd
from pathlib import Path

# --- CONFIG START ---
sys.path.insert(0, str(Path(__file__).parent.parent))

# Logger
try:
    from common.logger_config import setup_logger
    # Nome genérico para template, ajuste ao copiar
    logger = setup_logger("pipeline.transform.template") 
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("transform")

# Common Imports
from common.env_config import Config
# Importa a lógica de infraestrutura abstraída
from common.transform_utils import get_bronze_files, save_silver_chunk 
# --- CONFIG END ---

# --- PARÂMETROS TEMPLATE ---
# [TODO]: Ajustar estes parâmetros ao criar um novo arquivo
ENTITY_NAME = "entidade_exemplo" 
INPUT_FILE_PATTERN = "entidade_exemplo_part_*.jsonl" 
CHUNK_SIZE = 5000 

def transform_chunk(df_chunk: pd.DataFrame) -> pd.DataFrame:
    """
    Centraliza as Regras de Negócio de Transformação.
    Recebe um DataFrame cru (Bronze) e retorna tratado (Silver).
    """
    # [TODO]: Inserir regras de negócio específicas aqui
    
    # Exemplo 1: Tipagem
    # if 'data' in df_chunk.columns:
    #     df_chunk['data'] = pd.to_datetime(df_chunk['data'])
    
    # Exemplo 2: Filtros
    # df_chunk.dropna(subset=['id'], inplace=True)
    
    # Enriquecimento Padrão (Manter)
    df_chunk['processed_at'] = pd.Timestamp.now()
    
    return df_chunk

def main():
    logger.info("="*60)
    logger.info(f"🔨 INICIANDO TRANSFORM: {ENTITY_NAME}")
    
    # Busca arquivos usando a função comum e o padrão definido
    files = get_bronze_files(INPUT_FILE_PATTERN)
    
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
                # 1. Transformar (Lógica de Negócio)
                df_silver = transform_chunk(chunk)
                
                # 2. Definir nome de saída único
                base_name = Path(file_path).stem 
                out_name = f"{base_name}_silver_c{i}.parquet"
                
                # 3. Salvar (Lógica de Infra)
                # Passamos o df, o nome da entidade (para criar a pasta) e o nome do arquivo
                save_silver_chunk(df_silver, ENTITY_NAME, out_name)
                
                total_rows += len(df_silver)
                
        except Exception as e:
            logger.error(f"❌ Erro ao processar {file_path}: {e}")
            continue

    logger.info(f"🎉 Sucesso! Total registros processados: {total_rows}")
    logger.info("="*60)

if __name__ == "__main__":
    main()
