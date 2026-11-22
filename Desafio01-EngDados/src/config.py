"""Configuração central do pipeline — 100% orientada a variáveis de ambiente.

POR QUE ESTE MÓDULO EXISTE:
    O desafio exige gestão estrita de credenciais. Centralizamos aqui toda a
    configuração lida de variáveis de ambiente (`os.getenv`), com carga opcional
    do arquivo `.env` (python-dotenv). Assim:
      * Nenhuma chave/URL sensível fica fixa no código;
      * O mesmo código roda em dev, produção ou CI mudando apenas o ambiente;
      * O arquivo `.env` real fica fora do Git (`.gitignore`) — só o modelo
        `.env.example` (sem valores) é versionado.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

# python-dotenv é dependência declarada no requirements.txt; o try/except é só
# tolerância para ambientes mínimos (sem o pacote, seguimos com os valores já
# presentes nas variáveis de ambiente do sistema operacional).
try:
    from dotenv import load_dotenv

    load_dotenv()  # injeta as variáveis do .env (se existir) no ambiente
except ImportError:  # pragma: no cover
    pass

# ----------------------------------------------------------------------------
# Caminhos do projeto
# ----------------------------------------------------------------------------
# Todos derivados de `__file__` (e não de caminhos absolutos) para que o clone
# do repositório funcione em qualquer máquina. `parent.parent` = raiz do repo
# (a pasta Desafio01-EngDados, que contém src/).
BASE_DIR: Path = Path(__file__).resolve().parent.parent
DATA_RAW_DIR: Path = BASE_DIR / "data" / "raw"   # payloads brutos (auditoria)
OUTPUT_DIR: Path = BASE_DIR / "output"           # camada final (.parquet)
REPORTS_DIR: Path = BASE_DIR / "reports"        # relatórios de data quality

# ----------------------------------------------------------------------------
# Cadastro das cidades monitoradas
# ----------------------------------------------------------------------------
# Lista pequena, estável e parte da especificação da extração — por isso mora
# no código (e não numa tabela externa). latitude/longitude alimentam a chamada
# da API Open-Meteo; cidade/uf/região anotam o payload bruto na extração.
CIDADES: list[dict[str, object]] = [
    {"cidade": "São Paulo", "uf": "SP", "regiao": "Sudeste", "latitude": -23.5505, "longitude": -46.6333},
    {"cidade": "Rio de Janeiro", "uf": "RJ", "regiao": "Sudeste", "latitude": -22.9068, "longitude": -43.1729},
    {"cidade": "Brasília", "uf": "DF", "regiao": "Centro-Oeste", "latitude": -15.7939, "longitude": -47.8828},
    {"cidade": "Salvador", "uf": "BA", "regiao": "Nordeste", "latitude": -12.9777, "longitude": -38.5016},
    {"cidade": "Manaus", "uf": "AM", "regiao": "Norte", "latitude": -3.1190, "longitude": -60.0217},
]


# ----------------------------------------------------------------------------
# Leitores tipados de variáveis de ambiente (com valor padrão)
# ----------------------------------------------------------------------------
# Funções pequenas evitam repetir `os.getenv(...)` + conversão espalhada pelo
# código e garantem tipo correto (int/float/str) desde a leitura.
def _env_str(chave: str, padrao: str) -> str:
    return os.getenv(chave, padrao)


def _env_int(chave: str, padrao: int) -> int:
    return int(os.getenv(chave, str(padrao)))


def _env_float(chave: str, padrao: float) -> float:
    return float(os.getenv(chave, str(padrao)))


def _env_tuple_int(chave: str, padrao: tuple[int, ...]) -> tuple[int, ...]:
    bruto = os.getenv(chave)
    if bruto is None or not bruto.strip():
        return padrao
    return tuple(int(ano.strip()) for ano in bruto.split(",") if ano.strip())


@dataclass(frozen=True)
class Settings:
    """Snapshot imutável das configurações de uma execução.

    `frozen=True` gera um objeto somente-leitura: nada no pipeline pode alterar
    configurações no meio da execução (menos surpresa, mais reprodutibilidade).
    """

    # --- Fontes: 2 APIs públicas de DOMÍNIOS distintos -----------------------
    brasilapi_base_url: str        # BrasilAPI → feriados nacionais (domínio: dados públicos BR)
    openmeteo_archive_url: str     # Open-Meteo → histórico climático (domínio: meteorologia)

    # --- Resiliência HTTP ----------------------------------------------------
    request_timeout_s: float       # evita travar a execução se a API não responder
    max_retries: int               # nº máximo de tentativas por requisição
    retry_backoff_s: float         # base do backoff exponencial entre tentativas
    rate_limit_interval_s: float   # intervalo mínimo entre chamadas (rate-limiting)
    user_agent: str                # boa prática: identificar o cliente nas APIs públicas

    # --- Credenciais opcionais -----------------------------------------------
    # As duas APIs usadas são abertas; os campos existem para demonstrar o
    # gerenciamento seguro: se preenchidos no .env, são usados nos headers.
    brasilapi_token: str
    openmeteo_apikey: str

    # --- Janela de extração --------------------------------------------------
    feriados_anos: tuple[int, ...]
    clima_start: str
    clima_end: str


def get_settings() -> Settings:
    """Lê as configurações do ambiente (com padrões seguros) e devolve Settings.

    A data final padrão do clima é `hoje - 7 dias`: a API de histórico
    (archive) do Open-Meteo publica dados com defasagem de ~5 dias, então
    cortar a janela evita ler dias ainda não consolidados.
    """
    hoje = date.today()
    return Settings(
        brasilapi_base_url=_env_str("BRASILAPI_BASE_URL", "https://brasilapi.com.br/api"),
        openmeteo_archive_url=_env_str("OPENMETEO_ARCHIVE_URL", "https://archive-api.open-meteo.com/v1/archive"),
        request_timeout_s=_env_float("REQUEST_TIMEOUT_S", 30.0),
        max_retries=_env_int("MAX_RETRIES", 3),
        retry_backoff_s=_env_float("RETRY_BACKOFF_S", 1.5),
        rate_limit_interval_s=_env_float("RATE_LIMIT_INTERVAL_S", 0.5),
        user_agent=_env_str("HTTP_USER_AGENT", "Desafio01-EngDados/1.0 (pipeline educacional de dados)"),
        brasilapi_token=_env_str("BRASILAPI_TOKEN", ""),
        openmeteo_apikey=_env_str("OPENMETEO_APIKEY", ""),
        feriados_anos=_env_tuple_int("FERIADOS_ANOS", (2025, 2026)),
        clima_start=_env_str("CLIMA_START", "2025-01-01"),
        clima_end=_env_str("CLIMA_END", (hoje - timedelta(days=7)).isoformat()),
    )
