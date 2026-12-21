#!/bin/bash
# Cria a base analítica Medallion e aplica o schema Bronze/Silver/Gold.
set -euo pipefail

ANALYTICS_DB="${MEDALLION_ANALYTICS_DB:-medallion_analytics}"

echo "[sql-init] Criando database ${ANALYTICS_DB} (se necessário)..."

DB_EXISTS=$(psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -tAc \
  "SELECT 1 FROM pg_database WHERE datname = '${ANALYTICS_DB}'")

if [ "$DB_EXISTS" != "1" ]; then
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -c "CREATE DATABASE ${ANALYTICS_DB}"
  echo "[sql-init] Database ${ANALYTICS_DB} criado."
else
  echo "[sql-init] Database ${ANALYTICS_DB} já existe."
fi

echo "[sql-init] Aplicando schema Medallion em ${ANALYTICS_DB}..."
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "${ANALYTICS_DB}" \
  -f /sql/init.sql

echo "[sql-init] Schema Medallion pronto."
