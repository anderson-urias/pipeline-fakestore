import time
import os
import json
import requests # type: ignore
import logging
import glob
from pathlib import Path
from google.cloud import storage
from common.logger_config import setup_logger
from common.env_config import Config

logger = setup_logger("pipeline.common.utils")

def fazer_requisicao_com_retry(url: str, timeout, max_retries, params, headers) -> dict:
    """
    Tenta fazer o GET.
    Se falhar, espera (Backoff).
    Se falhar X vezes, desiste e retorna None.
    """
    logger.info(f"🔎 iniciar request resiliente -> url: {url} | timeout: {timeout}s | max_retries: {max_retries}")
    for attempt in range(1, max_retries + 1):
        logger.info(f"🔁 tentativa {attempt}/{max_retries} para {url}")
        try:
            resp = requests.get(url, timeout=timeout, params=params, headers=headers)
            if not resp.ok:
                logger.warning(f"⚠️  Erro HTTP {resp.status_code} em {url} (tentativa {attempt}/{max_retries})")
            else:
                try:
                    data = resp.json()
                    logger.info(f"✅ Requisição bem-sucedida em tentativa {attempt} -> {url}")
                    return data
                except ValueError:
                    logger.warning(f"⚠️  Resposta inválida (não é JSON): {url}")
        except requests.exceptions.RequestException as e:
            logger.warning(f"⚠️  Erro de rede em {url}: {e} (tentativa {attempt}/{max_retries})")
        backoff = 1 * (2 ** (attempt - 1))
        logger.debug(f"⏳ Aguardando backoff {backoff}s antes da próxima tentativa...")
        time.sleep(backoff)
    logger.error(f"❌ Falha após {max_retries} tentativas: {url}")
    return None

def obtem_token_api(url: str, timeout, max_retries, params, headers) -> str:

    logger.info("📡 Iniciando autenticação junto à API da FakeStore para a obtenção do Token")

    url = f"{url}/auth/login"

    credenciais = {
        "username": headers.get("username"),
        "password": headers.get("password")
    }

    for attempt in range(1, max_retries + 1):
        logger.info(f"🔁 tentativa {attempt}/{max_retries} para {url}")
        try:
            resp = requests.post(url, timeout=timeout, json=credenciais)
            if not resp.ok:
                logger.warning(f"⚠️  Erro HTTP {resp.status_code} em {url} (tentativa {attempt}/{max_retries})")
            else:
                try:
                    token = resp.json()
                    logger.info(f"✅ Requisição bem-sucedida em tentativa {attempt} -> {url}, retornando token.")
                    return token.get("token")
                except ValueError:
                    logger.warning(f"⚠️  Resposta inválida (não é JSON): {url}")
        except requests.exceptions.RequestException as e:
            logger.warning(f"⚠️  Erro de rede em {url}: {e} (tentativa {attempt}/{max_retries})")
        backoff = 1 * (2 ** (attempt - 1))
        logger.debug(f"⏳ Aguardando backoff {backoff}s antes da próxima tentativa...")
        time.sleep(backoff)
    logger.error(f"❌ Falha após {max_retries} tentativas: {url}")
    return None

def limpa_diretorio_bronze(entity_name: str, data_dir_bronze: str):
    """
    Limpa os arquivos da camada Bronze para a entidade específica.
    """
    if Config.AMBIENTE_PROD:
        # Modo Cloud (GCS)
        import gcsfs
        try:
            fs = gcsfs.GCSFileSystem(project=Config.PROJECT_ID)
            bucket = Config.BUCKET_NAME_BRONZE
            path_pattern = f"gs://{bucket}/{entity_name}*.jsonl"
            
            files = fs.glob(path_pattern)
            for file in files:
                fs.rm(file)
                logger.info(f"🗑️  Arquivo removido do GCS: {file}")
        except Exception as e:
            logger.error(f"❌ Erro ao limpar arquivos no GCS: {e}")
    else:
        # Modo Local
        bronze_dir = os.path.join(Config.BASE_DIR, "data", "data_bronze")
        if os.path.exists(bronze_dir):
            files = glob.glob(os.path.join(bronze_dir, f"{entity_name}*.jsonl"))
            if files:
                print(f"Arquivos encontrados para limpeza: {files}")
                for file in files:
                    os.remove(file)
                    logger.info(f"🗑️  Arquivo removido: {file}")
            else:
                logger.info(f"🧹 Nenhum arquivo encontrado para limpeza em: {bronze_dir} com padrão {entity_name}*.jsonl")


def salvar_no_disco(dados, numero_lote, output_filename_pattern, data_dir_bronze, arquivo_unico):
    """
    Salva um lote específico localmente.
    Recebe uma lista de dados (buffer).
    Gera arquivo JSONL separado por lote (Overwrite).
    """
    nome_arquivo = output_filename_pattern.format(numero_lote)
    caminho_arquivo = os.path.join(data_dir_bronze, nome_arquivo)

    logger.info(f"💾 Gravando lote {numero_lote} ({len(dados)} itens) em {caminho_arquivo}...")
    
    # Garante que o diretório existe
    os.makedirs(os.path.dirname(caminho_arquivo), exist_ok=True)
    
    if arquivo_unico:
        try:
            with open(caminho_arquivo, "w", encoding='utf-8') as f:
                linha_json = json.dumps(dados, ensure_ascii=False)
                f.write(linha_json + "\n")
            logger.info(f"✅ Salvamento concluído: {caminho_arquivo}")
        except Exception as e:
            logger.error(f"❌ Erro ao salvar no disco: {e}")
    else:
        try:
            with open(caminho_arquivo, "w", encoding='utf-8') as f:
                for item in dados:
                    linha_json = json.dumps(item, ensure_ascii=False)
                    f.write(linha_json + "\n")
            logger.info(f"✅ Salvamento concluído: {caminho_arquivo}")
        except Exception as e:
            logger.error(f"❌ Erro ao salvar no disco: {e}")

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
