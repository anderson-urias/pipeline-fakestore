import os
import json
import logging
from pathlib import Path
from google.cloud import storage
from common.logger_config import setup_logger

logger = setup_logger("pipeline.common.salvar_no_gcs")

def salvar_no_gcs(dados, numero_lote, output_filename_pattern, gcs_bucket_name, data_dir_bronze):
    """
    Salva um lote específico. Gera o JSONL em memória.
    Faz upload direto da memória para o GCS usando upload_from_string.
    """
    nome_arquivo = output_filename_pattern.format(numero_lote)
    # 1. Prepara o conteúdo em memória (String JSONL)
    # Isso evita I/O de disco para preparar o upload
    linhas = [json.dumps(item, ensure_ascii=False) for item in dados]
    conteudo_jsonl = "\n".join(linhas) + "\n"
    
    logger.info(f"📦 Lote {numero_lote} preparado em memória ({len(dados)} itens).")

    # 2. Sincroniza com Google Cloud Storage (Prioridade: RAM -> Nuvem)
    if gcs_bucket_name:
        try:
            # Mantém a estrutura de pastas no bucket
            blob_path = f"{data_dir_bronze}/{nome_arquivo}"
            logger.info(f"☁️  Enviando para o GCS (upload_from_string): gs://{gcs_bucket_name}/{blob_path}")
            
            client = storage.Client()
            bucket = client.bucket(gcs_bucket_name)
            blob = bucket.blob(blob_path)
            
            # Upload direto da string (UTF-8 implícito)
            blob.upload_from_string(conteudo_jsonl, content_type="application/json")
            logger.info("✅ Upload para o GCS realizado com sucesso.")
        except Exception as e:
            logger.error(f"❌ Erro ao enviar para o GCS: {e}")