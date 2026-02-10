import sys
import os
from pathlib import Path
import dotenv
import logging

# --- CONFIG START ---
# Adiciona diretório src ao path para imports relativos se necessário
sys.path.insert(0, str(Path(__file__).parent.parent))

# Logger Config (Tenta usar o do projeto ou fallback para básico)
try:
    from common.logger_config import setup_logger
    logger = setup_logger("pipeline.load.setup_gold")
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("setup_gold")

# Carrega Env Vars
dotenv.load_dotenv(Path(__file__).parent.parent.parent.parent / '.env')

# Variáveis do Projeto
PROJECT_ID = os.getenv("GCP_PROJECT_ID")
DATASET_ID = os.getenv("GCP_DATASET_ID_GOLD", "gold_analytics") # Nome do dataset no BQ
USE_BIGQUERY = os.getenv("USE_BIGQUERY", "false").lower() == "true" # Flag para trocar de engine

# Caminhos
BASE_DIR = Path(__file__).parent.parent.parent.parent
GOLD_DB_PATH = os.path.join(BASE_DIR, "data", "data_gold", "gold.duckdb")
# --- CONFIG END ---

def setup_duckdb():
    """
    Ambiente de Desenvolvimento: Cria tabelas no DuckDB local.
    """
    import duckdb
    
    logger.info(f"🦆 [DEV] Configurando Schema no DuckDB Local: {GOLD_DB_PATH}")
    os.makedirs(os.path.dirname(GOLD_DB_PATH), exist_ok=True)
    
    try:
        with duckdb.connect(GOLD_DB_PATH) as con:
            # EXEMPLO DE DDL PARA DUCKDB
            logger.info("🏗️  Criando tabelas de exemplo (DuckDB)...")
            
            con.execute("""
                CREATE TABLE IF NOT EXISTS dim_exemplo (
                    id INTEGER PRIMARY KEY,
                    nome VARCHAR,
                    data_cadastro DATE,
                    valor DECIMAL(10,2),
                    updated_at TIMESTAMP
                );
            """)
            logger.info("✅ Tabela dim_exemplo criada/verificada.")
            
    except Exception as e:
        logger.error(f"❌ Erro no DuckDB: {e}")
        raise

def setup_bigquery():
    """
    Ambiente de Produção: Cria tabelas no Google BigQuery.
    """
    from google.cloud import bigquery
    
    if not PROJECT_ID:
        logger.error("❌ GCP_PROJECT_ID não definido no .env")
        return

    logger.info(f"☁️  [PROD] Configurando Schema no BigQuery: {PROJECT_ID}.{DATASET_ID}")
    
    try:
        client = bigquery.Client(project=PROJECT_ID)
        dataset_ref = f"{PROJECT_ID}.{DATASET_ID}"
        
        # 1. Garante que o Dataset existe
        try:
            client.get_dataset(dataset_ref)
        except Exception:
            logger.info(f"⚠️ Dataset {dataset_ref} não encontrado. Criando...")
            dataset = bigquery.Dataset(dataset_ref)
            dataset.location = "southamerica-east1" # Ajuste a região conforme necessário
            client.create_dataset(dataset)
            logger.info("✅ Dataset criado.")

        # Helper para executar DDL
        def run_bq_ddl(sql, table_name):
            try:
                client.query(sql).result()
                logger.info(f"✅ Tabela {table_name} OK.")
            except Exception as e:
                logger.error(f"❌ Erro em {table_name}: {e}")
                raise

        # EXEMPLO DE DDL PARA BIGQUERY
        # Nota: Sintaxe ligeiramente diferente do DuckDB (Ex: INT64, STRING, STRUCT)
        run_bq_ddl(f"""
            CREATE TABLE IF NOT EXISTS `{dataset_ref}.dim_exemplo` (
                id INT64,
                nome STRING,
                data_cadastro DATE,
                valor NUMERIC,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
                PRIMARY KEY (id) NOT ENFORCED
            );
        """, "dim_exemplo")
        
    except Exception as e:
        logger.error(f"❌ Erro Gral BigQuery: {e}")
        raise

def main():
    logger.info("="*60)
    logger.info("🚀 INICIANDO SETUP DO SCHEMA GOLD")
    
    if USE_BIGQUERY:
        setup_bigquery()
    else:
        setup_duckdb()
        
    logger.info("🏁 Setup finalizado com sucesso.")
    logger.info("="*60)

if __name__ == "__main__":
    main()
