#!/usr/bin/env bash
# Verifica que gold.daily_kpis e gold.category_metrics não duplicam após re-run.
set -euo pipefail

ANALYTICS_DB="${MEDALLION_ANALYTICS_DB:-medallion_analytics}"
PGUSER="${POSTGRES_USER:-airflow}"

echo "=== Contagens GOLD ==="
psql -h postgres -U "$PGUSER" -d "$ANALYTICS_DB" -c "
SELECT 'daily_kpis' AS tabela, COUNT(*) AS linhas FROM gold.daily_kpis
UNION ALL
SELECT 'category_metrics', COUNT(*) FROM gold.category_metrics
UNION ALL
SELECT 'daily_kpis_unique_dates', COUNT(DISTINCT execution_date) FROM gold.daily_kpis
UNION ALL
SELECT 'category_unique_pairs', COUNT(DISTINCT (category, execution_date)) FROM gold.category_metrics;
"

echo "=== Snapshot daily_kpis ==="
psql -h postgres -U "$PGUSER" -d "$ANALYTICS_DB" -c "SELECT * FROM gold.daily_kpis ORDER BY execution_date;"

echo "=== Snapshot category_metrics ==="
psql -h postgres -U "$PGUSER" -d "$ANALYTICS_DB" -c "
SELECT category, product_count, avg_price, units_sold, estimated_revenue, execution_date
FROM gold.category_metrics
ORDER BY execution_date, category;
"
