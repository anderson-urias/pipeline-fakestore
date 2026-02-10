import sys
import logging
from pathlib import Path
import pandas as pd

# --- CONFIG START ---
sys.path.insert(0, str(Path(__file__).parent.parent))

# Logger Setup
try:
    from common.logger_config import setup_logger
    logger = setup_logger("pipeline.load.dimensoes")
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("load_dimensoes")

# Common Imports (Nova Arquitetura)
from common.env_config import Config
from common.storage import resolve_silver_source
from common.duckdb_utils import duckdb_full_load
from common.bigquery_utils import bigquery_full_load
# --- CONFIG END ---

# ---------------------------------------------------------
# LOAD TASKS (DIMENSIONS - FULL LOAD)
# ---------------------------------------------------------

def load_dim_clientes():
    TABLE = "dim_clientes"
    
    # Resolve Source
    source = resolve_silver_source(table_name=TABLE)
    
    if Config.USE_BIGQUERY:
        bigquery_full_load(TABLE, source)
    else:
        logger.info(f"📖 Lendo {source}...")
        try:
            df = pd.read_parquet(source)
            duckdb_full_load(TABLE, df)
        except (FileNotFoundError, OSError):
            logger.error(f"Arquivo {source} não encontrado.")

def load_dim_produtos():
    """Exemplo de outra dimensão"""
    TABLE = "dim_produtos"
    # source = resolve_silver_source(table_name=TABLE)
    # ... Lógica identica a dim_clientes ...
    pass

def main():
    logger.info("="*60)
    logger.info("🚀 INICIANDO CARGA DIMENSÕES (FULL LOAD - Refatorado)")
    
    try:
        # Load Dimensions
        load_dim_clientes()
        # load_dim_produtos()
        
    except Exception as e:
        logger.exception("❌ Falha crítica no pipeline de dimensões.")
        sys.exit(1)
        
    logger.info("🏁 Carga de dimensões finalizada.")

if __name__ == "__main__":
    main()
