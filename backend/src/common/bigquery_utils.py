from google.cloud import bigquery
import logging
from .env_config import Config

logger = logging.getLogger("bigquery_utils")

def _get_client():
    return bigquery.Client(project=Config.PROJECT_ID)

def bigquery_full_load(table_name, source_uri):
    """
    Load Job com WRITE_TRUNCATE.
    """
    client = _get_client()
    table_ref = Config.get_bq_table_ref(table_name)
    
    logger.info(f"☁️  [BigQuery] Full Load: {table_ref} <- {source_uri}")

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
    )
    
    try:
        load_job = client.load_table_from_uri(source_uri, table_ref, job_config=job_config)
        load_job.result()
        logger.info(f"✅ Full Load Finalizado.")
    except Exception as e:
        logger.error(f"❌ Erro BQ Full Load {table_name}: {e}")
        raise

def bigquery_merge(table_name, primary_key, source_uri):
    """
    Merge usando Tabela Externa Temporária.
    """
    client = _get_client()
    table_ref = Config.get_bq_table_ref(table_name)
    staging_ref = f"{table_ref}_staging_tmp"
    
    logger.info(f"☁️  [BigQuery] Merge: {table_ref}")

    try:
        # 1. External Table DDL
        client.query(f"""
            CREATE OR REPLACE EXTERNAL TABLE `{staging_ref}`
            OPTIONS (format = 'PARQUET', uris = ['{source_uri}'])
        """).result()
        
        # 2. Ensure Target Exists
        try:
            client.get_table(table_ref)
        except Exception:
            logger.info("⚠️ Tabela alvo não existe. Criando via CTAS...")
            client.query(f"CREATE TABLE `{table_ref}` AS SELECT * FROM `{staging_ref}`").result()
            client.query(f"DROP TABLE `{staging_ref}`")
            return

        # 3. Dynamic Merge
        # Get columns from staging to build query
        schema = client.get_table(staging_ref).schema
        cols = [f.name for f in schema]
        
        update_clause = ", ".join([f"T.{c}=S.{c}" for c in cols if c != primary_key])
        insert_cols = ", ".join(cols)
        insert_vals = ", ".join([f"S.{c}" for c in cols])
        
        sql = f"""
        MERGE `{table_ref}` T
        USING `{staging_ref}` S
        ON T.{primary_key} = S.{primary_key}
        WHEN MATCHED THEN UPDATE SET {update_clause}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """
        
        client.query(sql).result()
        logger.info(f"✅ Merge Finalizado.")
        
        # Cleanup
        client.query(f"DROP TABLE `{staging_ref}`")
        
    except Exception as e:
        logger.error(f"❌ Erro BQ Merge {table_name}: {e}")
        # Cleanup attempt
        try: client.query(f"DROP TABLE IF EXISTS `{staging_ref}`")
        except: pass
        raise
