#!/usr/bin/env bash
# ----------------------------------------------------------------------------
# run.sh — Execução ponta a ponta do pipeline Desafio01-EngDados
#
# POR QUE ESTE SCRIPT EXISTE:
#   O desafio pede um executável único que orquestre o pipeline inteiro.
#   Este script (1) instala as dependências exatas do requirements.txt,
#   (2) executa o orquestrador src/main.py (extração → transformação →
#   persistência → data quality) e (3) devolve código de saída != 0 se
#   qualquer validação de qualidade falhar (integração com CI/CD).
#
# Uso:  bash run.sh
# ----------------------------------------------------------------------------
set -euo pipefail
# `set -euo pipefail` = aborta no primeiro erro (-e), em variável indefinida (-u)
# ou em qualquer comando de um pipe que falhar (pipefail) — evita seguir com
# um pipeline parcialmente quebrado.

cd "$(dirname "$0")"
# Garante execução a partir da raiz do projeto, não importa de onde chamem.

echo "[run.sh] 1/2 Instalando dependências (requirements.txt)..."
python3 -m pip install --quiet --disable-pip-version-check -r requirements.txt

echo "[run.sh] 2/2 Executando o pipeline (src/main.py)..."
python3 -m src.main

echo "[run.sh] Pipeline concluido. Dataset em output/ e relatorio de qualidade em reports/."
