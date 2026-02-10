import sys
import logging
from pathlib import Path
import pandas as pd

# --- CONFIG START ---
sys.path.insert(0, str(Path(__file__).parent.parent))

# Logger Setup
try:
    from common.logger_config import setup_logger
    logger = setup_logger("pipeline.load.fatos")
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("load_fatos")

# Common Imports (Nova Arquitetura)
from common.env_config import Config
from common.storage import resolve_silver_source
from common.duckdb_utils import duckdb_upsert
from common.bigquery_utils import bigquery_merge
# --- CONFIG END ---

# ---------------------------------------------------------
# LOAD TASKS
# ---------------------------------------------------------

def load_fact_cobrancas():
    TABLE = "fact_cobrancas"
    PK = "cobranca_id"
    
    # Obtem source (Local ou Cloud)
    source = resolve_silver_source(table_name=TABLE, file_pattern="asaas_cobrancas_silver_part_*.parquet")
    
    if Config.USE_BIGQUERY:
        bigquery_merge(TABLE, PK, source)
    else:
        logger.info(f"📖 Lendo {source}...")
        try:
            # Para padrões glob, pandas read_parquet aceita wildcards
            df = pd.read_parquet(source) # Lida com part-*
            duckdb_upsert(TABLE, PK, df)
        except (FileNotFoundError, OSError):
            logger.error(f"Arquivo {source} não encontrado.")

def load_fact_movimentacoes_financeiras():
    TABLE = "fact_movimentacoes_financeiras"
    PK = "movimentacao_id"
    
    source = resolve_silver_source(table_name=TABLE)
    
    if Config.USE_BIGQUERY:
        bigquery_merge(TABLE, PK, source)
    else:
        try:
            df = pd.read_parquet(source)
            duckdb_upsert(TABLE, PK, df)
        except (FileNotFoundError, OSError):
            logger.error(f"Arquivo {source} não encontrado.")

def main():
    logger.info("="*60)
    logger.info("🚀 INICIANDO CARGA FATOS (Refatorado)")
    
    try:
        load_fact_cobrancas()
        load_fact_movimentacoes_financeiras()
        
    except Exception as e:
        logger.exception("❌ Falha crítica no pipeline de fatos.")
        sys.exit(1)
        
    logger.info("🏁 Carga de fatos finalizada.")

if __name__ == "__main__":
    main()
