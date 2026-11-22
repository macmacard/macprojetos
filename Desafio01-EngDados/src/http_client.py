"""Cliente HTTP resiliente: rate-limiting + retentativas com backoff exponencial.

POR QUE ESTE MÓDULO EXISTE:
    O desafio exige resiliência a falhas nas requisições HTTP. Toda chamada a
    API externa do pipeline passa por este módulo, que concentra três
    mecanismos de robustez:

    1. RATE-LIMITING — garante intervalo mínimo entre chamadas, respeitando
       limites de uso das APIs públicas (evita HTTP 429 / bloqueio de IP).
    2. RETENTATIVAS COM BACKOFF EXPONENCIAL + JITTER — em falhas transitórias
       (timeout, erro de conexão, HTTP 429 e 5xx) espera cada vez mais antes
       de tentar de novo; o *jitter* (ruído aleatório) evita que vários
       clientes retentem em sincronia (thundering herd).
    3. CLASSIFICAÇÃO DE ERROS — erros 4xx (exceto 429) são do cliente e NÃO
       devem ser retentados (retentar só gasta cota); falhas transitórias sim.
"""
from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass, field
from typing import Any

import requests

logger = logging.getLogger(__name__)

# Tipo do conteúdo JSON aceito (um objeto ou uma lista de objetos)
JSONRetorno = dict[str, Any] | list[Any]


class APIError(Exception):
    """Erro definitivo na chamada de API (esgotadas retentativas ou erro 4xx)."""


@dataclass
class EstatisticasHTTP:
    """Auditoria das chamadas HTTP — alimenta o relatório de execução.

    Ter essas métricas permite provar, no relatório de qualidade, quantas
    chamadas foram feitas e quantas precisaram de retentativa.
    """

    chamadas: int = 0
    tentativas: int = 0
    retentativas: int = 0
    chamadas_com_erro: int = 0
    urls: list[str] = field(default_factory=list)


# Instância única compartilhada por todo o pipeline (padrão do módulo)
STATS = EstatisticasHTTP()


class RateLimiter:
    """Limitador simples de taxa por intervalo mínimo entre requisições.

    POR QUE `time.monotonic` (e não `time.time`): o relógio de parede pode ser
    ajustado pelo sistema (NTP) no meio da execução; o relógio monotônico só
    avança — intervalos calculados com ele nunca ficam negativos.
    """

    def __init__(self, intervalo_s: float) -> None:
        self._intervalo_s = intervalo_s
        self._ultimo_t: float | None = None

    def aguardar(self) -> None:
        agora = time.monotonic()
        if self._ultimo_t is not None:
            decorrido = agora - self._ultimo_t
            restante = self._intervalo_s - decorrido
            if restante > 0:
                logger.debug("rate-limit: aguardando %.2fs antes da próxima chamada", restante)
                time.sleep(restante)
        self._ultimo_t = time.monotonic()


# Limitador global: TODA chamada do pipeline passa por ele, mesmo chamado
# de módulos distintos.
LIMITADOR = RateLimiter(intervalo_s=0.5)  # reconfigurado pelo main via config


def _dormir_backoff(tentativa: int, base_s: float) -> None:
    """Backoff exponencial com jitter: base^tentativa + aleatório [0, 0.5[.

    Exemplo com base 1.5s: ~1.5s → ~2.3s → ~3.4s. O acréscimo aleatório
    distribui as retentativas no tempo.
    """
    espera = base_s**tentativa + random.uniform(0.0, 0.5)
    logger.warning("tentativa %d falhou; aguardando %.2fs antes de retentar", tentativa, espera)
    time.sleep(espera)


def get_json(
    url: str,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout_s: float = 30.0,
    max_retries: int = 3,
    backoff_s: float = 1.5,
) -> JSONRetorno:
    """Executa GET com rate-limiting e retentativas; devolve JSON parseado.

    Levanta `APIError` quando a falha é definitiva: erro 4xx do cliente
    (requisição malformada / sem permissão) ou esgotadas as retentativas.
    """
    STATS.chamadas += 1
    STATS.urls.append(url)
    ultima_exc: Exception | None = None

    for tentativa in range(1, max_retries + 1):
        STATS.tentativas += 1
        LIMITADOR.aguardar()  # respeita o intervalo mínimo entre chamadas
        try:
            resposta = requests.get(url, params=params, headers=headers, timeout=timeout_s)
        except (requests.Timeout, requests.ConnectionError) as exc:
            # Falhas transitórias de rede: valem retentativa.
            ultima_exc = exc
            STATS.retentativas += 1
            logger.warning("falha de rede em %s: %s", url, exc)
            _dormir_backoff(tentativa, backoff_s)
            continue

        if resposta.status_code == 429 or 500 <= resposta.status_code < 600:
            # 429 (limite excedido) e 5xx (falha do servidor) são transitórios.
            STATS.retentativas += 1
            # Se a API informa Retry-After, respeitamos antes do próprio backoff.
            espera_header = float(resposta.headers.get("Retry-After", 0) or 0)
            espera = espera_header if espera_header > 0 else backoff_s**tentativa + random.uniform(0.0, 0.5)
            logger.warning(
                "HTTP %d em %s (corpo: %.100s); aguardando %.2fs",
                resposta.status_code, url, resposta.text, espera,
            )
            time.sleep(espera)
            continue

        if not resposta.ok:
            # 4xx definitivo (ex.: 404, 403): retentar não resolve — falha já.
            STATS.chamadas_com_erro += 1
            raise APIError(f"HTTP {resposta.status_code} em {url}: {resposta.text[:200]}")

        try:
            return resposta.json()
        except ValueError as exc:  # corpo não é JSON válido
            STATS.chamadas_com_erro += 1
            raise APIError(f"Resposta não-JSON de {url}: {resposta.text[:200]}") from exc

    STATS.chamadas_com_erro += 1
    raise APIError(f"Esgotadas {max_retries} tentativas para {url}") from ultima_exc
