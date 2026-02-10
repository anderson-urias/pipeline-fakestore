import time
import requests # type: ignore
import logging
from common.logger_config import setup_logger

logger = setup_logger("pipeline.common.fazer_requisicao_com_retry")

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