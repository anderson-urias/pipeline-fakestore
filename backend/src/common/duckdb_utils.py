import duckdb
import os
import logging
from .env_config import Config

logger = logging.getLogger("duckdb_utils")

def _get_connection():
    os.makedirs(os.path.dirname(Config.LOCAL_GOLD_PATH), exist_ok=True)
    return duckdb.connect(Config.LOCAL_GOLD_PATH)

def duckdb_full_load(table_name, df_data):
    """
    Executa Truncate + Insert no DuckDB.
    """
    if df_data is None or df_data.empty:
        logger.warning(f"⚠️  [DuckDB] Dados vazios para {table_name}.")
        return

    try:
        with _get_connection() as con:
            con.register('df_staging', df_data)
            
            # Create Table if Not Exists (CTAS)
            con.execute(f"CREATE TABLE IF NOT EXISTS {table_name} AS SELECT * FROM df_staging LIMIT 0")
            
            # Truncate & Load
            con.execute(f"DELETE FROM {table_name}") 
            con.execute(f"INSERT INTO {table_name} SELECT * FROM df_staging")
            logger.info(f"🦆 [DuckDB] Full Load OK: {table_name} ({len(df_data)} rows)")
            
    except Exception as e:
        logger.error(f"❌ Erro DuckDB Full Load {table_name}: {e}")
        raise

def duckdb_upsert(table_name, primary_key, df_data):
    """
    Executa Delete Existing + Insert no DuckDB.
    """
    if df_data is None or df_data.empty:
        logger.warning(f"⚠️  [DuckDB] Dados vazios para {table_name}.")
        return

    try:
        with _get_connection() as con:
            con.register('df_staging', df_data)
            
            # Check existence
            exists = con.execute(f"SELECT count(*) FROM information_schema.tables WHERE table_name = '{table_name}'").fetchone()[0] > 0

            if not exists:
                con.execute(f"CREATE TABLE {table_name} AS SELECT * FROM df_staging")
                logger.info(f"🦆 [DuckDB] Tabela criada: {table_name}")
            else:
                # Delete Matches
                con.execute(f"""
                    DELETE FROM {table_name} 
                    WHERE {primary_key} IN (SELECT {primary_key} FROM df_staging)
                """)
                # Insert New/Updated
                con.execute(f"INSERT INTO {table_name} SELECT * FROM df_staging")
                logger.info(f"🦆 [DuckDB] Upsert OK: {table_name} ({len(df_data)} rows)")
                
    except Exception as e:
        logger.error(f"❌ Erro DuckDB Upsert {table_name}: {e}")
        raise
