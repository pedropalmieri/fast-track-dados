#!/usr/bin/env bash
# Entro na pasta do projeto para o comando funcionar de qualquer diretório.
set -euo pipefail
cd "$(dirname "$0")"

# Isolo as dependências para que a execução não altere o Python dos meus outros projetos.
if [ ! -x .venv/bin/python ]; then
    "${PYTHON:-python3}" -m venv .venv
fi
.venv/bin/python -m pip install --disable-pip-version-check --quiet -r requirements.txt
exec .venv/bin/python -m src.entrega_databricks "$@"
