#!/usr/bin/env bash
# Bootstrap Airflow: Connection medallion_analytics + Pool medallion_pool
set -euo pipefail

CONN_ID="${MEDALLION_CONN_ID:-medallion_analytics}"
ANALYTICS_DB="${MEDALLION_ANALYTICS_DB:-medallion_analytics}"
POOL_NAME="medallion_pool"
POOL_SLOTS=3

echo "[init_airflow] Aguardando metadados do Airflow..."
for i in $(seq 1 60); do
  if airflow db check >/dev/null 2>&1; then
    echo "[init_airflow] Banco de metadados OK."
    break
  fi
  sleep 5
  if [ "$i" -eq 60 ]; then
    echo "[init_airflow] Timeout aguardando metadados." >&2
    exit 1
  fi
done

if airflow connections get "$CONN_ID" >/dev/null 2>&1; then
  echo "[init_airflow] Connection '$CONN_ID' já existe — recriando."
  airflow connections delete "$CONN_ID" || true
fi

airflow connections add "$CONN_ID" \
  --conn-type postgres \
  --conn-host postgres \
  --conn-login "${POSTGRES_USER:-airflow}" \
  --conn-password "${POSTGRES_PASSWORD:-airflow}" \
  --conn-schema "${ANALYTICS_DB}" \
  --conn-port 5432

echo "[init_airflow] Connection '$CONN_ID' criada."

airflow pools set "$POOL_NAME" "$POOL_SLOTS" \
  "Pool do pipeline Medallion (bronze/silver/gold)"

# Despausa o DAG principal para a demo
airflow dags unpause medallion_ecommerce_pipeline || true

echo "[init_airflow] Pool '$POOL_NAME' com $POOL_SLOTS slots pronto."
echo "[init_airflow] Bootstrap concluído."
