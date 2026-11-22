"""Pacote src — pipeline de dados do Desafio 01 (Trilha de Engenharia de Dados).

Módulos:
    config        → configurações via variáveis de ambiente (.env / os.getenv)
    http_client  → cliente HTTP resiliente (rate-limiting + retentativas)
    extract      → extração das duas APIs públicas (BrasilAPI e Open-Meteo)
    transform    → transformações SQL no DuckDB (desaninhamento, dedup, JOIN...)
    data_quality → validações automatizadas + relatório de auditoria (JSON/CSV)
    main         → orquestrador ponta a ponta

O `__init__.py` marca esta pasta como pacote Python, permitindo executar o
pipeline com `python -m src.main` a partir da raiz do projeto.
"""
