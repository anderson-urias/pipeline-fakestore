import json
import logging
import os
from common.logger_config import setup_logger

logger = setup_logger("pipeline.common.salvar_no_disco")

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