import sys
import logging
import os
from pathlib import Path
import pandas as pd
import duckdb

# --- CONFIG START ---
sys.path.insert(0, str(Path(__file__).parent.parent))

from common.logger_config import setup_logger
logger = setup_logger("pipeline.load.dimensoes")

# Common Imports (Nova Arquitetura)
from common.env_config import Config
from common.load_utils import limpa_diretorio_gold, setup_duckdb_gcs
# --- CONFIG END ---

# ---------------------------------------------------------
# LOAD TASKS (FACTS - FULL LOAD)
# ---------------------------------------------------------

def load_fact_vendas():
    TABLE = "Fato_Vendas"
    
    # 1. Obter caminho da Origem (Silver) e Destino (Gold) localmente para DuckDB
    local_dir_silver_carrinhos = str(Path(Config.LOCAL_SILVER_PATH) / "carrinhos_parte_*.parquet")
    local_dir_gold_fact_vendas = str(Path(Config.LOCAL_GOLD_PATH) / f"{TABLE}.parquet")

    # 2. Obter caminho da Origem (Silver) e Destino (Gold) ambos no GCS.
    prod_dir_silver_carrinhos = f"gs://{Config.BUCKET_NAME_SILVER}/carrinhos_parte_*.parquet"
    prod_dir_gold_fact_vendas = f"gs://{Config.BUCKET_NAME_GOLD}/{TABLE}.parquet"

    if Config.AMBIENTE_PROD:
        logger.info(f"🚀 Iniciando carga PROD (GCS -> GCS) da tabela {TABLE}...")
        
        try:

            # Limpar Gold antes de carregar (Full Load)
            limpa_diretorio_gold(TABLE)

            # Caminho do arquivo SQL
            sql_file_path = Path(__file__).parent / "sql" / "load_fact_vendas.sql"
            
            # Ler o conteúdo do SQL
            with open(sql_file_path, "r") as f:
                query_template = f.read()
            
            # Injetar os caminhos dinamicamente
            query_final = query_template.format(
                dir_silver_carrinhos=prod_dir_silver_carrinhos,
                dir_gold_fact_vendas=prod_dir_gold_fact_vendas
            )
            
            # USAR UMA CONEXÃO DUCKDB EXPLÍCITA
            con = duckdb.connect()
            setup_duckdb_gcs(con) # Configura GCS antes da query
            
            con.execute(query_final)
            logger.info(f"✅ Carga {TABLE} concluída com sucesso (GCS).")
            
        except (FileNotFoundError, OSError, duckdb.Error) as e:
            logger.error(f"Erro na carga PROD: {e}")
            raise # Re-raise para o main pegar o erro


    else:
        logger.info(f"📖 Lendo SQL template e processando...")
        logger.info(f"   Origem: {local_dir_silver_carrinhos}")
        logger.info(f"   Destino: {local_dir_gold_fact_vendas}")

        try:

            # Limpar Gold antes de carregar (Full Load)
            limpa_diretorio_gold(TABLE)

            # Caminho do arquivo SQL
            sql_file_path = Path(__file__).parent / "sql" / "load_fact_vendas.sql"
            
            # Ler o conteúdo do SQL
            with open(sql_file_path, "r") as f:
                query_template = f.read()
            
            # Injetar os caminhos dinamicamente
            query_final = query_template.format(
                dir_silver_carrinhos=local_dir_silver_carrinhos,
                dir_gold_fact_vendas=local_dir_gold_fact_vendas
            )
            
            # Executar
            duckdb.sql(query_final)
            logger.info(f"✅ Carga {TABLE} concluída com sucesso (DuckDB Local).")
            
        except (FileNotFoundError, OSError) as e:
            logger.error(f"Erro ao ler arquivo ou executar SQL: {e}")


def main():
    logger.info("="*60)
    logger.info("🚀 INICIANDO CARGA DE FATOS (FULL LOAD)")

    try:
        # Load Fatos
        logger.info("🔄 Iniciando carga de fatos...")
        load_fact_vendas()
        logger.info("-"*40)
    except Exception as e:
        logger.exception("❌ Falha crítica no pipeline de fatos.")
        sys.exit(1)
        
    logger.info("🏁 Carga de fatos finalizada.")
    logger.info("-"*40)

if __name__ == "__main__":
    main()
