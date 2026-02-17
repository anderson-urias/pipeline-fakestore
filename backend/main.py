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
        "name": "Extract Produtos", 
        "module": "extract.produtos",
        "description": "Extração de dados referente aos produtos da API Fonte -> Bronze"
    },
    {
        "name": "Extract Carrinhos", 
        "module": "extract.carrinhos",
        "description": "Extração de dados referente aos carrinhos da API Fonte -> Bronze"
    },
    {
        "name": "Extract Usuários", 
        "module": "extract.usuarios",
        "description": "Extração de dados referente aos usuários da API Fonte -> Bronze"
    },
    {
        "name": "Extract Cotação Dólar-Real", 
        "module": "extract.cotacao_dolar_real",
        "description": "Extração de dados referente à cotação dólar-real da API Fonte -> Bronze"
    },
    {
        "name": "Transform Produtos", 
        "module": "transform.produtos",
        "description": "Transformação dos dados de produtos da camada Bronze -> Silver"
    },
    {
        "name": "Transform Usuários", 
        "module": "transform.usuarios",
        "description": "Transformação dos dados de usuários da camada Bronze -> Silver"
    },
        {
        "name": "Transform Carrinhos", 
        "module": "transform.carrinhos",
        "description": "Transformação dos dados de carrinhos da camada Bronze -> Silver"
    },
    {
        "name": "Load Tabelas Dimensões", 
        "module": "load.dimensoes",
        "description": "Carregamento das tabelas dimensões da camada Silver -> Gold"
    },
    {
        "name": "Load Tabelas Fatos", 
        "module": "load.fatos",
        "description": "Carregamento das tabelas fatos da camada Silver -> Gold"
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
    tempo_de_inicio = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    logger.info("=" * 70)
    logger.info("🚀 ORQUESTRAÇÃO DO PIPELINE DE DADOS")
    logger.info(f"🕒 Início: {tempo_de_inicio}")
    logger.info("=" * 70)

    # Verifica ambiente antes de começar
    try:
        from common.env_config import Config
        mode = "☁️  CLOUD (BigQuery/GCS)" if Config.AMBIENTE_PROD else "💻 LOCAL (DuckDB/Disco)"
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
    tempo_de_termino = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    tempo_de_execucao = datetime.strptime(tempo_de_termino, '%Y-%m-%d %H:%M:%S') - datetime.strptime(tempo_de_inicio, '%Y-%m-%d %H:%M:%S')
    logger.info("=" * 70)
    logger.info(f"🏆 PIPELINE CONCLUÍDO COM SUCESSO!")
    logger.info(f"📊 Etapas executadas: {success_count}/{total_stages}")
    logger.info(f"🕒 Início: {tempo_de_inicio}")
    logger.info(f"🕒 Fim: {tempo_de_termino}")
    logger.info(f"⏱️  Tempo de execução: {tempo_de_execucao}")
    logger.info("=" * 70)
    
    sys.exit(0)

if __name__ == "__main__":
    main()
