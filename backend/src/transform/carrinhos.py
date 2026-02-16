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
    logger = setup_logger("pipeline.transform.carrinhos") 
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("transform")

# Common Imports
from common.env_config import Config
# Importa a lógica de infraestrutura abstraída
from common.transform_utils import get_bronze_files, save_silver_chunk, clear_silver_directory
# Importa a função para pegar arquivos da camada Silver (para usar no join, se necessário)
from common.load_utils import get_silver_files

# --- CONFIG END ---

# --- PARÂMETROS TEMPLATE ---
# [TODO]: Ajustar estes parâmetros ao criar um novo arquivo
ENTITY_NAME = "carrinhos" 
INPUT_FILE_PATTERN = "carrinhos_parte_*.jsonl" 
CHUNK_SIZE = 5000 

INPUT_PRODUTOS_FILE_PATTERN = "produtos_parte_*.parquet"

def remove_colunas_desnecessarias(chunk):
    colunas_para_remover = ['id'] 
    df_limpo = chunk.drop(columns=colunas_para_remover, errors='coerce')
    return df_limpo

def transforma_carrinhos(chunk):
    df_exploded = chunk.explode("products")

    df_normalized = pd.json_normalize(df_exploded["products"])

    df_final = pd.concat(
        [df_exploded.drop(columns=["products"]).reset_index(drop=True),
        df_normalized],
        axis=1
    )
    return df_final

def remove_colunas_desnecessarias(df):
    colunas_para_remover = ['id'] 
    df_limpo = df.drop(columns=colunas_para_remover, errors='coerce')
    return df_limpo

def transforma_carrinhos(df):
    df_exploded = df.explode("products")

    df_normalized = pd.json_normalize(df_exploded["products"])

    df_final = pd.concat(
        [df_exploded.drop(columns=["products"]).reset_index(drop=True),
        df_normalized],
        axis=1
    )
    return df_final

def insere_valor_da_compra_na_linha(row: pd.Series, chunk_produtos: pd.DataFrame) -> float:
    """
    Dada uma linha do DataFrame de carrinhos, calcula o valor total da compra.
    Função auxiliar para ser aplicada linha a linha, buscando o preço do produto no DataFrame de produtos.
    """
    total = 0.0
    produto_id = row['productId']
    quantidade = row['quantity']
    
    # Busca o preço do produto no DataFrame de produtos
    preco = chunk_produtos.loc[chunk_produtos['id'] == produto_id, 'preco_real'].values[0]
    
    total += preco * quantidade
    
    return total

def insere_coluna_valor_da_compra(chunk_carrinhos: pd.DataFrame, chunk_produtos: pd.DataFrame) -> pd.DataFrame:
    """
    Dado o DataFrame de carrinhos, insere uma nova coluna 'valor_total' com o valor total da compra.
    """
    chunk_carrinhos['valor_total'] = chunk_carrinhos.apply(lambda row: insere_valor_da_compra_na_linha(row, chunk_produtos), axis=1)
    return chunk_carrinhos

def renomeia_colunas(chunk_carrinhos: pd.DataFrame) -> pd.DataFrame:
    df_renomeado = chunk_carrinhos.rename(columns={
        'userId': 'usuario_id',
        'date': 'data_compra',
        'productId': 'produto_id',
        'quantity': 'quantidade'
    })
    return df_renomeado

def transform_chunk(df_chunk: pd.DataFrame, files_produtos: list) -> pd.DataFrame:
    df_chunk = remove_colunas_desnecessarias(df_chunk)
    df_chunk = transforma_carrinhos(df_chunk)
    df_chunk = insere_coluna_valor_da_compra(df_chunk, pd.read_parquet(files_produtos[0]))
    df_chunk = renomeia_colunas(df_chunk)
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

    # Busca arquivos de produtos usando a função comum e o padrão definido
    files_produtos = get_silver_files(INPUT_PRODUTOS_FILE_PATTERN)
    
    if not files_produtos:
        logger.warning(f"⚠️  Nenhum arquivo encontrado para o padrão: {INPUT_PRODUTOS_FILE_PATTERN}")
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
                df_silver = transform_chunk(chunk, files_produtos)
                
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
