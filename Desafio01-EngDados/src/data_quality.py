"""Data Quality automatizado + relatório de auditoria (JSON e CSV).

POR QUE VALIDAR LENDO O PARQUET (e não a tabela em memória):
    As validações rodam sobre o ARQUIVO FINAL entregue ao consumidor — assim
    testamos exatamente o que será consumido, incluindo a leitura com
    particionamento Hive (ano=/mes=), e não um estado intermediário que
    poderia divergir do que foi gravado.

VALIDAÇÕES IMPLEMENTADAS (todas exigidas no desafio):
    1. SCHEMA        — colunas e tipos presentes conforme o contrato
    2. NULL RATIO    — proporção de nulos por coluna crítica
    3. UNICIDADE     — chave de negócio (cidade, data) sem repetição
    4. INTERVALO    — valores dentro de faixas plausíveis (física/clima)
    5. VOLUMETRIA    — nº de linhas coerente com a janela extraída
"""
from __future__ import annotations

import csv
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import CIDADES, Settings

logger = logging.getLogger(__name__)

PASS, FAIL = "PASS", "FAIL"

# Contrato de schema da camada final: coluna -> tipo DuckDB esperado.
# ano/mes vêm das pastas de partição Hive (ano=2026/mes=3) e o DuckDB 2.0
# infere o tipo numérico delas automaticamente (BIGINT).
SCHEMA_ESPERADO: dict[str, str] = {
    "cidade": "VARCHAR",
    "uf": "VARCHAR",
    "regiao": "VARCHAR",
    "latitude": "DOUBLE",
    "longitude": "DOUBLE",
    "data": "DATE",
    "t_max": "DOUBLE",
    "t_min": "DOUBLE",
    "chuva_mm": "DOUBLE",
    "vento_max": "DOUBLE",
    "eh_feriado": "INTEGER",
    "nome_feriado": "VARCHAR",
    "tipo_feriado": "VARCHAR",
    "amplitude_termica": "DOUBLE",
    "temperatura_media": "DOUBLE",
    "chuva_7d_mm": "DOUBLE",
    "categoria_chuva": "VARCHAR",
    "categoria_termica": "VARCHAR",
    "ano": "BIGINT",
    "mes": "BIGINT",
}

# Colunas críticas + limite tolerado de nulos (5%)
COLUNAS_NULL_RATIO: dict[str, float] = {
    "cidade": 0.0,
    "data": 0.0,
    "t_max": 0.05,
    "t_min": 0.05,
    "chuva_mm": 0.05,
    "vento_max": 0.05,
}

# Faixas plausíveis para variáveis climáticas no Brasil (evita
# absurdos físicos: 80°C, chuva negativa etc. — erros silenciosos de API)
REGRAS_INTERVALO: dict[str, tuple[str, str, float | None]] = {
    "t_max entre -5 e 55 graus": ("t_max BETWEEN -5 AND 55", "t_max", None),
    "t_min entre -5 e 45 graus": ("t_min BETWEEN -5 AND 45", "t_min", None),
    "t_min nao excede t_max": ("t_min <= t_max", "t_min", None),
    "chuva_mm nao negativa": ("chuva_mm >= 0", "chuva_mm", None),
    "vento_max nao negativo": ("vento_max >= 0", "vento_max", None),
    "eh_feriado é 0 ou 1": ("eh_feriado IN (0, 1)", "eh_feriado", None),
}


def _check(categoria: str, regra: str, ok: bool, detalhe: str, metrica: Any = None) -> dict[str, Any]:
    """Padroniza um resultado de validação (dict serializável em JSON)."""
    return {
        "categoria": categoria,
        "regra": regra,
        "status": PASS if ok else FAIL,
        "metrica": metrica,
        "detalhes": detalhe,
    }


def _sql(con, sql: str) -> Any:
    """Executa uma query escalar de validação (1 linha, 1 valor)."""
    return con.execute(sql).fetchone()[0]


def validar_schema(con, settings: Settings) -> dict[str, Any]:
    """1) SCHEMA — colunas e tipos do Parquet conforme o contrato.

    `DESCRIBE SELECT ... LIMIT 0` é barato (não varre dados) e devolve o
    plano de tipos exatamente como o consumidor os verá.
    """
    # DESCRIBE devolve (column_name, column_type, null, key, default, extra);
    # pegamos só as duas primeiras posições — nome e tipo.
    colunas = {
        linha[0]: linha[1]
        for linha in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{_glob_output()}') LIMIT 0"
        ).fetchall()
    }
    faltando = sorted(set(SCHEMA_ESPERADO) - set(colunas))
    extras = sorted(set(colunas) - set(SCHEMA_ESPERADO))
    tipo_errado = {c: f"{colunas[c]} != {t}" for c, t in SCHEMA_ESPERADO.items() if colunas.get(c) != t}
    ok = not faltando and not extras and not tipo_errado
    return _check(
        "schema",
        "Contrato de colunas e tipos respeitado",
        ok,
        f"faltam={faltando}; extras={extras}; tipos_divergentes={tipo_errado or 'nenhum'}",
        metrica=len(colunas),
    )


def validar_null_ratio(con, settings: Settings) -> list[dict[str, Any]]:
    """2) NULL RATIO — proporção de nulos por coluna crítica (limite por coluna).

    AVG(CASE WHEN col IS NULL THEN 1 ELSE 0 END) calcula a proporção direto
    em SQL — sem baixar os dados para memória Python.
    """
    resultados = []
    for coluna, limite in COLUNAS_NULL_RATIO.items():
        ratio = float(
            _sql(con, f"SELECT AVG(CASE WHEN {coluna} IS NULL THEN 1.0 ELSE 0.0 END) FROM read_parquet('{_glob_output()}')")
        )
        ok = ratio <= limite
        resultados.append(
            _check(
                "null_ratio",
                f"Nulos em '{coluna}' <= {limite:.0%}",
                ok,
                f"ratio={ratio:.4f}; limite={limite}",
                metrica=round(ratio, 6),
            )
        )
    return resultados


def validar_unicidade(con, settings: Settings) -> dict[str, Any]:
    """3) UNICIDADE — (cidade, data) deve ser única na camada final.

    Se a chave duplicar, qualquer agregação do consumidor dobraria valores.
    """
    total = int(_sql(con, f"SELECT COUNT(*) FROM read_parquet('{_glob_output()}')"))
    distintos = int(_sql(con, f"SELECT COUNT(DISTINCT (cidade, data)) FROM read_parquet('{_glob_output()}')"))
    ok = total == distintos
    return _check(
        "unicidade",
        "Chave de negocio (cidade, data) unica",
        ok,
        f"total={total}; distintos={distintos}; duplicatas={total - distintos}",
        metrica=total - distintos,
    )


def validar_intervalos(con, settings: Settings) -> list[dict[str, Any]]:
    """4) INTERVALO — valores dentro de faixas plausíveis (testes de intervalo).

    Cada regra conta as VIOLAÇÕES em SQL; violação zero → PASS.
    """
    resultados = []
    for regra, (condicao, coluna, _) in REGRAS_INTERVALO.items():
        violacoes = int(
            _sql(con, f"SELECT COUNT(*) FROM read_parquet('{_glob_output()}') WHERE NOT ({condicao})")
        )
        resultados.append(
            _check("intervalo", regra, violacoes == 0, f"violacoes={violacoes}", metrica=violacoes)
        )

    # Janela temporal: datas fora do período extraído indicariam bug no
    # particionamento ou dados de outra janela misturados.
    fora_janela = int(
        _sql(
            con,
            f"""SELECT COUNT(*) FROM read_parquet('{_glob_output()}')
                WHERE data < DATE '{settings.clima_start}'
                   OR data > DATE '{settings.clima_end}'""",
        )
    )
    resultados.append(
        _check(
            "intervalo",
            "data dentro da janela de extracao",
            fora_janela == 0,
            f"fora_janela={fora_janela}; janela={settings.clima_start}..{settings.clima_end}",
            metrica=fora_janela,
        )
    )

    # Particionamento consistente: ano/mes das pastas batem com a data da linha
    divergencia_particao = int(
        _sql(
            con,
            f"""SELECT COUNT(*) FROM read_parquet('{_glob_output()}')
                WHERE CAST(ano AS INT) != year(data) OR CAST(mes AS INT) != month(data)""",
        )
    )
    resultados.append(
        _check(
            "intervalo",
            "particao ano/mes consistente com a data da linha",
            divergencia_particao == 0,
            f"linhas_divergentes={divergencia_particao}",
            metrica=divergencia_particao,
        )
    )
    return resultados


def validar_volumetria(con, settings: Settings) -> dict[str, Any]:
    """5) VOLUMETRIA — linhas == nº de cidades × nº de dias da janela.

    Se uma cidade perder dias (falha de API mal tratada), essa checagem pega
    o problema que nenhuma outra regra detectaria.
    """
    inicio, fim = settings.clima_start, settings.clima_end
    dias_esperados = int(
        _sql(con, f"SELECT date_diff('day', DATE '{inicio}', DATE '{fim}') + 1")
    )
    esperado = len(CIDADES) * dias_esperados
    total = int(_sql(con, f"SELECT COUNT(*) FROM read_parquet('{_glob_output()}')"))
    ok = total == esperado
    return _check(
        "volumetria",
        "Total de linhas = cidades x dias da janela",
        ok,
        f"esperado={esperado} ({len(CIDADES)} cidades x {dias_esperados} dias); obtido={total}",
        metrica=total,
    )


# ----------------------------------------------------------------------------
# Relatório de auditoria (JSON + CSV)
# ----------------------------------------------------------------------------
def gerar_relatorio(
    con,
    settings: Settings,
    metricas_transformacao: dict[str, int],
    contexto: dict[str, Any],
    reports_dir: Path,
) -> tuple[Path, Path, str]:
    """Executa todas as validações e grava o relatório JSON + CSV.

    O relatório é o artefato de GOVERNANÇA do pipeline: prova o que foi
    validado, com qual resultado e em qual contexto de execução.
    Devolve (json, csv, status_geral) — status != PASS faz o main() falhar.
    """
    checks: list[dict[str, Any]] = [
        validar_schema(con, settings),
        *validar_null_ratio(con, settings),
        validar_unicidade(con, settings),
        *validar_intervalos(con, settings),
        validar_volumetria(con, settings),
    ]

    total = len(checks)
    aprovados = sum(1 for c in checks if c["status"] == PASS)
    status_geral = PASS if aprovados == total else FAIL

    relatorio = {
        "pipeline": "Desafio01-EngDados",
        "gerado_em": datetime.now(timezone.utc).isoformat(),
        "status_geral": status_geral,
        "resumo": {
            "total_de_validacoes": total,
            "aprovadas": aprovados,
            "falhas": total - aprovados,
        },
        "fontes_de_dados": {
            "brasilapi": "https://brasilapi.com.br/api/feriados/v1/{ano} (feriados nacionais)",
            "open_meteo": "https://archive-api.open-meteo.com/v1/archive (historico climatico diario)",
        },
        "janela_de_extracao": {
            "clima": f"{settings.clima_start} a {settings.clima_end}",
            "feriados": ", ".join(str(a) for a in settings.feriados_anos),
            "cidades": [str(c["cidade"]) for c in CIDADES],
        },
        "metricas_de_transformacao": metricas_transformacao,
        "contexto_de_execucao": contexto,
        "validacoes": checks,
    }

    reports_dir.mkdir(parents=True, exist_ok=True)
    caminho_json = reports_dir / "data_quality_report.json"
    caminho_csv = reports_dir / "data_quality_report.csv"

    caminho_json.write_text(
        json.dumps(relatorio, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    # Versão CSV (uma linha por validação) para quem prefere planilha/Excel
    with caminho_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["categoria", "regra", "status", "metrica", "detalhes"])
        for c in checks:
            writer.writerow([c["categoria"], c["regra"], c["status"], c["metrica"], c["detalhes"]])

    logger.info("Relatorio de qualidade: %s (%d/%d validacoes PASS)", caminho_json, aprovados, total)
    return caminho_json, caminho_csv, status_geral


# O glob dos arquivos finais é usado por todas as validações; função única
# para garantir consistência (qualquer mudança de layout muda num lugar só).
def _glob_output() -> str:
    from .config import OUTPUT_DIR

    return str(OUTPUT_DIR / "clima_feriados" / "**" / "*.parquet")
