import os
import sys
import importlib
import logging
from datetime import datetime
from pathlib import Path

# --- CONFIGURAÇÃO DE PATH PARA ENCONTRAR OS MÓDULOS ---
# Adiciona backend/src ao path para que seja possível importar 'extract.extract' etc.
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SRC_DIR = os.path.join(BASE_DIR, 'src')
sys.path.insert(0, SRC_DIR)

# --- CONFIG LOGGER (Fallback) ---
# Tenta usar o logger centralizado, senão cria um básico
try:
    from common.logger_config import setup_logger
    logger = setup_logger("pipeline.orchestrator")
except ImportError:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("orchestrator")

# --- DEFINIÇÃO DAS ETAPAS DO PIPELINE ---
# Estrutura: 'nome_modulo': 'caminho.do.import'
# Isso reflete a estrutura: src/extract/extract.py -> extract.extract
PIPELINE_STAGES = [
    {
        "name": "Extract", 
        "module": "extract.extract",
        "description": "Extração de dados da API Fonte -> Bronze"
    },
    {
        "name": "Transform", 
        "module": "transform.transform",
        "description": "Limpeza e Enriquecimento Bronze -> Silver"
    },
    {
        "name": "Setup Gold Schema",
        "module": "load.setup_gold_schema",
        "description": "Criação de Tabelas/Datasets (Gold)"
    },
    {
        "name": "Load Dimensões", 
        "module": "load.dimensoes",
        "description": "Carga Full das Dimensões Silver -> Gold"
    },
    {
        "name": "Load Fatos", 
        "module": "load.fatos",
        "description": "Upsert Incremental das Fatos Silver -> Gold"
    }
]

def run_stage(stage_config):
    """
    Executa uma etapa carregando o módulo dinamicamente e rodando a funçao main().
    """
    module_name = stage_config["module"]
    stage_friendly_name = stage_config["name"]
    
    logger.info(f"▶️  Executando: {stage_friendly_name} ({module_name})...")
    
    try:
        # Importação Dinâmica
        module = importlib.import_module(module_name)

        if not hasattr(module, 'main'):
            logger.error(f"❌ O módulo '{module_name}' não possui função 'main()'.")
            return False

        # Executa o entrypoint do módulo
        module.main()
        
        logger.info(f"✅ {stage_friendly_name} concluído.")
        return True

    except ImportError as e:
        logger.error(f"❌ Módulo não encontrado: {module_name}. Verifique os nomes e pastas. Erro: {e}")
        return False
    except Exception as e:
        logger.exception(f"❌ Falha crítica em '{stage_friendly_name}': {e}")
        return False

def main():
    logger.info("=" * 70)
    logger.info("🚀 ORQUESTRAÇÃO DO PIPELINE DE DADOS")
    logger.info(f"🕒 Início: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 70)

    # Verifica ambiente antes de começar
    try:
        from common.env_config import Config
        mode = "☁️  CLOUD (BigQuery/GCS)" if Config.USE_BIGQUERY else "💻 LOCAL (DuckDB/Disco)"
        logger.info(f"🛠️  Modo de Execução: {mode}")
    except ImportError:
        logger.warning("⚠️  Config.env não carregado corretamente.")

    success_count = 0
    total_stages = len(PIPELINE_STAGES)

    for stage in PIPELINE_STAGES:
        logger.info("-" * 30)
        success = run_stage(stage)
        
        if success:
            success_count += 1
        else:
            logger.error("\n🛑 PIPELINE INTERROMPIDO POR ERRO.")
            logger.info(f"❌ Etapa falha: {stage['name']}")
            sys.exit(1) # Encerra pipeline imediatamente ao erro

    # Relatório Final
    logger.info("=" * 70)
    logger.info(f"🏆 PIPELINE CONCLUÍDO COM SUCESSO!")
    logger.info(f"📊 Etapas executadas: {success_count}/{total_stages}")
    logger.info(f"🕒 Fim: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 70)
    
    sys.exit(0)

if __name__ == "__main__":
    main()
