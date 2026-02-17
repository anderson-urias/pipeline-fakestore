import sys
import logging
import pandas as pd
from pathlib import Path

# --- CONFIG START ---
sys.path.insert(0, str(Path(__file__).parent.parent))

# Logger
try:
    from common.logger_config import setup_logger
    logger = setup_logger("pipeline.transform.produtos")
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("transform")

# Common Imports
from common.env_config import Config
from common.transform_utils import get_bronze_files, save_silver_chunk, limpa_diretorio_silver # <--- Importando abstração
# --- CONFIG END ---

# --- PARÂMETROS ---
ENTITY_NAME = "produtos" # Ajustado de 'entidade_exemplo'
INPUT_FILE_PATTERN = "produtos_parte_*.jsonl"
INPUT_FILE_COTACAO = "cotacao_dolar_real.jsonl"
CHUNK_SIZE = 5000 

# --- REGRAS DE NEGÓCIO DE TRANSFORMAÇÃO ---
def converter_preco_para_real(df_chunk, cotacao):
    df_chunk['preco_real'] = (df_chunk['price'] * cotacao).round(2)
    return df_chunk

def normaliza_rating(df_chunk):
    df_rating = df_chunk['rating'].apply(pd.Series)
    df_rating.columns = ['rating_rate', 'rating_count']
    df_chunk = pd.concat([df_chunk, df_rating], axis=1)
    df_chunk = df_chunk.drop(columns=['rating'])
    return df_chunk

def renomeia_colunas(df_chunk):
    df_chunk = df_chunk.rename(columns={
        'title': 'titulo',
        'price': 'preco_dolar',
        'description': 'descricao',
        'category': 'categoria',
        'image': 'imagem',
        'rating_rate': 'avaliacao',
        'rating_count': 'quantidade_avaliacoes'
    })
    return df_chunk

# --- LÓGICA DE TRANSFORMAÇÃO CENTRALIZADA ---
def transform_chunk(chunk: pd.DataFrame, cotacao_dolar_real: float) -> pd.DataFrame:
    chunk = converter_preco_para_real(chunk, cotacao_dolar_real)
    chunk = normaliza_rating(chunk)
    chunk = renomeia_colunas(chunk)
    return chunk

# --- MAIN ---
def main():
    logger.info("="*60)
    logger.info(f"🔨 INICIANDO TRANSFORM: {ENTITY_NAME}")
    
    # Usa a função genérica passando o padrão específico deste arquivo
    files = get_bronze_files(INPUT_FILE_PATTERN)
    
    if not files:
        logger.warning(f"⚠️  Nenhum arquivo encontrado para o padrão: {INPUT_FILE_PATTERN}")
        return

    # Verificar se o arquivo de cotação existe (necessário para enriquecer os dados)
    cotacao_arquivo = get_bronze_files(INPUT_FILE_COTACAO)

    if not cotacao_arquivo:
        logger.warning(f"⚠️  Arquivo de cotação não encontrado: {INPUT_FILE_COTACAO}")
        return

    # Ler a cotação do dólar para real
    cotacao_df = pd.read_json(cotacao_arquivo[0], lines=True)
    cotacao_dolar_real = cotacao_df['compra'].iloc[0]

    # Limpa a camada Silver para esta entidade antes de salvar os novos arquivos
    
    logger.info(f"🧹 Limpando camada Silver para a entidade: {ENTITY_NAME}")
    limpa_diretorio_silver(ENTITY_NAME)

    total_rows = 0
    
    for file_path in files:
        logger.info(f"📖 Processando arquivo: {file_path}")
        try:
            chunks = pd.read_json(file_path, lines=True, chunksize=CHUNK_SIZE)
            
            for i, chunk in enumerate(chunks):
                # 1. Transformar (Lógica de Negócio)
                df_silver = transform_chunk(chunk, cotacao_dolar_real)
                
                # 2. Definir nome
                base_name = Path(file_path).stem
                out_name = f"{base_name}.parquet"
                
                # 3. Salvar (Lógica de Infra)
                save_silver_chunk(df_silver, ENTITY_NAME, out_name)
                
                total_rows += len(df_silver)
                
        except Exception as e:
            logger.error(f"❌ Erro ao processar {file_path}: {e}")
            continue

    logger.info(f"🎉 Sucesso! Total registros processados: {total_rows}")
    logger.info("="*60)

if __name__ == "__main__":
    main()
