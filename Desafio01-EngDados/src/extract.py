"""Camada de EXTRAÇÃO — consumo de 2 APIs públicas de domínios distintos.

FONTES:
    1. BrasilAPI  /feriados/v1/{ano}  → feriados nacionais do Brasil
       (domínio: dados públicos brasileiros)
    2. Open-Meteo /v1/archive         → histórico climático diário
       (domínio: meteorologia)

POR QUE SALVAR O JSON BRUTO EM data/raw/:
    Persistir o payload bruto (com timestamp no nome do arquivo) cria uma
    trilha de auditoria: dá para reconferir qualquer número da camada final
    contra a resposta original da API, e reexecutar a transformação sem
    nova chamada HTTP (economia de cota + reprodutibilidade).
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import CIDADES, DATA_RAW_DIR, Settings
from .http_client import get_json

logger = logging.getLogger(__name__)

# Variáveis climáticas diárias que o pipeline consome. Escolhemos 4 métricas
# essenciais (temperatura máx/mín, precipitação e vento) porque cobrem a
# análise pretendida sem inflar a chamada à API.
VARIAVEIS_DIARIAS: list[str] = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "windspeed_10m_max",
]


def _headers(settings: Settings) -> dict[str, str]:
    """Monta headers HTTP. Credenciais só entram se existirem no ambiente.

    A Open-Meteo aceita a chave via header `X-Open-Meteo-Api-Key` e a BrasilAPI
    via `Authorization: Bearer`. Como as duas APIs são abertas, os tokens são
    opcionais — mas o código demonstra o padrão correto: credencial vem de
    variável de ambiente, nunca hardcoded.
    """
    headers = {"User-Agent": settings.user_agent}
    if settings.brasilapi_token:
        headers["Authorization"] = f"Bearer {settings.brasilapi_token}"
    return headers


def extrair_feriados(settings: Settings) -> list[dict[str, Any]]:
    """Consulta o endpoint de feriados nacionais da BrasilAPI por ano.

    Retorna uma lista de dicts como:
        {"date": "2026-01-01", "name": "Confraternização mundial",
         "type": "national", "weekday": "quinta-feira"}
    """
    feriados: list[dict[str, Any]] = []
    for ano in settings.feriados_anos:
        url = f"{settings.brasilapi_base_url}/feriados/v1/{ano}"
        logger.info("Extraindo feriados de %d: %s", ano, url)
        payload = get_json(
            url,
            headers=_headers(settings),
            timeout_s=settings.request_timeout_s,
            max_retries=settings.max_retries,
            backoff_s=settings.retry_backoff_s,
        )
        # Fail-fast: valida o formato esperado ANTES de seguir o pipeline.
        # Se a API mudar o contrato, o erro estoura aqui, na origem.
        if not isinstance(payload, list) or not all(isinstance(f, dict) for f in payload):
            raise ValueError(f"Payload inesperado de {url}: esperava lista de objetos")
        logger.info("  %d feriados nacionais em %d", len(payload), ano)
        feriados.extend(payload)
    return feriados


def extrair_clima(settings: Settings) -> list[dict[str, Any]]:
    """Consulta o histórico climático diário do Open-Meteo para as cidades.

    A API aceita várias cidades NA MESMA CHAMADA (listas de latitudes e
    longitudes separadas por vírgula) e devolve um ARRAY de objetos — um por
    cidade, na MESMA ORDEM do pedido. Cada objeto tem `daily`, um STRUCT com
    arrays paralelos (time[], temperature_2m_max[], ...) — a coleção aninhada
    que o SQL desaninha na transformação.
    """
    params: dict[str, Any] = {
        "latitude": ",".join(str(c["latitude"]) for c in CIDADES),
        "longitude": ",".join(str(c["longitude"]) for c in CIDADES),
        "start_date": settings.clima_start,
        "end_date": settings.clima_end,
        "daily": ",".join(VARIAVEIS_DIARIAS),
        "timezone": "America/Sao_Paulo",  # datas já no fuso local do Brasil
    }
    headers = _headers(settings)
    if settings.openmeteo_apikey:  # chave opcional (API aberta), se configurada
        headers["X-Open-Meteo-Api-Key"] = settings.openmeteo_apikey

    logger.info(
        "Extraindo clima de %d cidades (%s a %s): %s",
        len(CIDADES), settings.clima_start, settings.clima_end,
        settings.openmeteo_archive_url,
    )
    payload = get_json(
        settings.openmeteo_archive_url,
        params=params,
        headers=headers,
        timeout_s=settings.request_timeout_s,
        max_retries=settings.max_retries,
        backoff_s=settings.retry_backoff_s,
    )

    # Fail-fast: um objeto por cidade, na ordem pedida.
    if not isinstance(payload, list) or len(payload) != len(CIDADES):
        raise ValueError(
            f"Open-Meteo devolveu {len(payload) if isinstance(payload, list) else type(payload)} "
            f"localizações; esperava {len(CIDADES)}"
        )

    # Anota o contexto da requisição no próprio payload bruto: a resposta da
    # API não traz o nome da cidade (só coordenadas aproximadas ao grid), então
    # casamos a posição do array com o cadastro CIDADES e gravamos cidade/uf/
    # região junto aos dados. Isso mantém o JSON bruto autossuficiente.
    for item, cidade in zip(payload, CIDADES):
        item["cidade"] = cidade["cidade"]
        item["uf"] = cidade["uf"]
        item["regiao"] = cidade["regiao"]
    return payload


def _salvar_bruto(nome: str, payload: Any) -> Path:
    """Persiste o payload bruto em data/raw/ com timestamp UTC no nome.

    `ensure_ascii=False` preserva acentuação legível (auditoria amigável) e
    `indent=2` facilita inspeção manual — o arquivo é pequeno.
    """
    DATA_RAW_DIR.mkdir(parents=True, exist_ok=True)
    carimbo = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    caminho = DATA_RAW_DIR / f"{nome}_{carimbo}.json"
    caminho.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    logger.info("Payload bruto salvo em %s", caminho)
    return caminho


def extrair_tudo(settings: Settings) -> tuple[Path, Path]:
    """Orquestra a extração das duas fontes e devolve os caminhos brutos.

    Ordem: BrasilAPI primeiro (fonte menor) para falhar rápido se houver
    problema de conectividade, antes da chamada maior do Open-Meteo.
    """
    feriados = extrair_feriados(settings)
    clima = extrair_clima(settings)
    return (
        _salvar_bruto("brasilapi_feriados", feriados),
        _salvar_bruto("openmeteo_clima", clima),
    )
