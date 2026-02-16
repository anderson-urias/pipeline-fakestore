import sys
import logging
import pandas as pd
import hashlib
from pathlib import Path

# --- CONFIG START ---
sys.path.insert(0, str(Path(__file__).parent.parent))

# Logger
try:
    from common.logger_config import setup_logger
    # Nome genérico para template, ajuste ao copiar
    logger = setup_logger("pipeline.transform.usuarios") 
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("transform")

# Common Imports
from common.env_config import Config
# Importa a lógica de infraestrutura abstraída
from common.transform_utils import get_bronze_files, save_silver_chunk, clear_silver_directory 
# --- CONFIG END ---

# --- PARÂMETROS TEMPLATE ---
# [TODO]: Ajustar estes parâmetros ao criar um novo arquivo
ENTITY_NAME = "usuarios" 
INPUT_FILE_PATTERN = "usuarios_parte_*.jsonl" 
CHUNK_SIZE = 5000 

def remove_colunas_desnecessarias(chunk: pd.DataFrame) -> pd.DataFrame:
    colunas_para_remover = ['id', 'phone', '__v']
    df_limpo = chunk.drop(columns=colunas_para_remover)
    return df_limpo

def normaliza_nome(chunk: pd.DataFrame) -> pd.DataFrame:
    df_nome = chunk['name'].apply(pd.Series)
    chunk = pd.concat([chunk, df_nome], axis=1)
    chunk = chunk.drop(columns=['name'])
    return chunk
    
def normaliza_address(chunk: pd.DataFrame) -> pd.DataFrame:
    df_normalizado = pd.json_normalize(chunk['address'])
    chunk = pd.concat([chunk, df_normalizado], axis=1)
    chunk = chunk.drop(columns=['address'])
    return chunk

def normaliza_username_password(chunk: pd.DataFrame) -> pd.DataFrame:
    chunk['username'] = chunk['username'].apply(lambda x: hashlib.sha256(str(x).encode()).hexdigest())
    chunk['password'] = chunk['password'].apply(lambda x: hashlib.sha256(str(x).encode()).hexdigest())
    return chunk

def renomeia_colunas(chunk: pd.DataFrame) -> pd.DataFrame:
    chunk = chunk.rename(columns={
        'city': 'cidade',
        'username': 'nome_usuario',
        'street': 'rua',
        'city': 'cidade',
        'number': 'numero',
        'zipcode': 'cep',
        'password': 'senha',
        'geolocation.lat': 'latitude',
        'geolocation.long': 'longitude'
    })
    return chunk

def transform_chunk(chunk: pd.DataFrame) -> pd.DataFrame:
    chunk = remove_colunas_desnecessarias(chunk)
    chunk = normaliza_nome(chunk)
    chunk = normaliza_address(chunk)
    chunk = normaliza_username_password(chunk)
    chunk = renomeia_colunas(chunk)
    return chunk

def main():
    logger.info("="*60)
    logger.info(f"🔨 INICIANDO TRANSFORM: {ENTITY_NAME}")
    
    # Busca arquivos usando a função comum e o padrão definido
    files = get_bronze_files(INPUT_FILE_PATTERN)
    
    if not files:
        logger.warning(f"⚠️  Nenhum arquivo encontrado para o padrão: {INPUT_FILE_PATTERN}")
        logger.warning("   Verifique se o Extract rodou corretamente.")
        return

    # Limpa a camada Silver para esta entidade antes de salvar os novos arquivos
    
    logger.info(f"🧹 Limpando camada Silver para a entidade: {ENTITY_NAME}")
    clear_silver_directory(ENTITY_NAME)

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
                out_name = f"{base_name}_silver_{i}.parquet"
                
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
