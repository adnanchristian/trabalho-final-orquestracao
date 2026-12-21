"""
Medallion E-commerce Analytics — Bronze → Silver → Gold (Apache Airflow)

Domínio: catálogo + carrinhos FakeStore API (com seed local offline).
Camadas:
  BRONZE  — payload JSON bruto + metadados de ingestão
  SILVER  — produtos e itens de carrinho tipados/limpos
  GOLD    — KPIs por categoria e resumo diário (UPSERT idempotente)

Requisitos demonstrados:
  schedule, retries, idempotência, tasks modulares, persistência, UI Airflow
"""

from __future__ import annotations

import json
import logging
from datetime import timedelta
from typing import Any

import pendulum
from airflow.decorators import dag, task, task_group
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.context import Context

from medallion.io_utils import (
    FAKESTORE_CARTS_URL,
    FAKESTORE_PRODUCTS_URL,
    fetch_json_with_fallback,
)

logger = logging.getLogger(__name__)

MEDALLION_CONN_ID = "medallion_analytics"
MEDALLION_POOL = "medallion_pool"
TZ = pendulum.timezone("America/Sao_Paulo")
SOURCE_SYSTEM = "fakestore"


def _simulate_alert(event: str, context: Context) -> None:
    ti = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "?"
    task_id = ti.task_id if ti else "?"
    run_id = context.get("run_id", "?")
    msg = (
        f"[ALERTA Medallion] event={event} dag={dag_id} "
        f"task={task_id} run_id={run_id}"
    )
    logger.warning("SIMULATE_ALERT %s", msg)
    print(msg)


def on_failure_callback(context: Context) -> None:
    _simulate_alert("FAILURE", context)


def on_retry_callback(context: Context) -> None:
    _simulate_alert("RETRY", context)


def on_success_callback(context: Context) -> None:
    _simulate_alert("SUCCESS", context)


def _logical_execution_date() -> str:
    context = get_current_context()
    logical = context.get("data_interval_start") or context.get("logical_date")
    if logical is None:
        raise ValueError("Contexto Airflow sem data_interval_start/logical_date.")
    return pendulum.instance(logical).in_timezone(TZ).date().isoformat()


def _hook() -> PostgresHook:
    return PostgresHook(postgres_conn_id=MEDALLION_CONN_ID)


@dag(
    dag_id="medallion_ecommerce_pipeline",
    description=(
        "Arquitetura Medalhão: FakeStore → bronze → silver → gold "
        "(métricas e-commerce idempotentes)."
    ),
    schedule="0 7 * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz=TZ),
    catchup=False,
    tags=["medallion", "bronze", "silver", "gold", "ecommerce", "trabalho-final"],
    default_args={
        "owner": "adnan-christian",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": on_failure_callback,
    },
    doc_md=__doc__,
    max_active_runs=1,
)
def medallion_ecommerce_pipeline():
    """DAG principal — Medalhão e-commerce."""

    # =========================================================================
    # BRONZE — ingestão bruta (API + fallback seed)
    # =========================================================================
    @task_group(group_id="bronze")
    def tg_bronze():
        @task(
            task_id="ingest_products_bronze",
            retries=3,
            retry_delay=timedelta(seconds=20),
            retry_exponential_backoff=True,
            max_retry_delay=timedelta(minutes=5),
            on_failure_callback=on_failure_callback,
            on_retry_callback=on_retry_callback,
            on_success_callback=on_success_callback,
            pool=MEDALLION_POOL,
            doc_md="Bronze: GET /products com fallback seed offline.",
        )
        def ingest_products_bronze() -> dict[str, Any]:
            execution_date = _logical_execution_date()
            products, source_mode = fetch_json_with_fallback(
                FAKESTORE_PRODUCTS_URL,
                "products.json",
            )
            hook = _hook()
            sql = """
                INSERT INTO bronze.products_raw
                    (source_system, source_mode, payload, execution_date, ingested_at)
                VALUES
                    (%(source_system)s, %(source_mode)s, %(payload)s::jsonb,
                     %(execution_date)s, NOW())
                ON CONFLICT (execution_date, source_system) DO UPDATE SET
                    source_mode = EXCLUDED.source_mode,
                    payload     = EXCLUDED.payload,
                    ingested_at = NOW()
            """
            hook.run(
                sql,
                parameters={
                    "source_system": SOURCE_SYSTEM,
                    "source_mode": source_mode,
                    "payload": json.dumps(products),
                    "execution_date": execution_date,
                },
            )
            logger.info(
                "Bronze products: %s itens (mode=%s, date=%s)",
                len(products),
                source_mode,
                execution_date,
            )
            return {
                "execution_date": execution_date,
                "source_mode": source_mode,
                "product_count": len(products),
            }

        @task(
            task_id="ingest_carts_bronze",
            retries=3,
            retry_delay=timedelta(seconds=20),
            retry_exponential_backoff=True,
            pool=MEDALLION_POOL,
            doc_md="Bronze: GET /carts com fallback seed offline.",
        )
        def ingest_carts_bronze() -> dict[str, Any]:
            execution_date = _logical_execution_date()
            carts, source_mode = fetch_json_with_fallback(
                FAKESTORE_CARTS_URL,
                "carts.json",
            )
            hook = _hook()
            sql = """
                INSERT INTO bronze.carts_raw
                    (source_system, source_mode, payload, execution_date, ingested_at)
                VALUES
                    (%(source_system)s, %(source_mode)s, %(payload)s::jsonb,
                     %(execution_date)s, NOW())
                ON CONFLICT (execution_date, source_system) DO UPDATE SET
                    source_mode = EXCLUDED.source_mode,
                    payload     = EXCLUDED.payload,
                    ingested_at = NOW()
            """
            hook.run(
                sql,
                parameters={
                    "source_system": SOURCE_SYSTEM,
                    "source_mode": source_mode,
                    "payload": json.dumps(carts),
                    "execution_date": execution_date,
                },
            )
            logger.info(
                "Bronze carts: %s itens (mode=%s, date=%s)",
                len(carts),
                source_mode,
                execution_date,
            )
            return {
                "execution_date": execution_date,
                "source_mode": source_mode,
                "cart_count": len(carts),
            }

        products_meta = ingest_products_bronze()
        carts_meta = ingest_carts_bronze()
        return products_meta, carts_meta

    # =========================================================================
    # SILVER — limpeza / tipagem / normalização
    # =========================================================================
    @task_group(group_id="silver")
    def tg_silver(bronze_meta: tuple[dict[str, Any], dict[str, Any]]):
        @task(task_id="transform_products_silver", pool=MEDALLION_POOL)
        def transform_products_silver(
            bronze_meta: tuple[dict[str, Any], dict[str, Any]],
        ) -> int:
            execution_date = bronze_meta[0]["execution_date"]
            hook = _hook()
            raw = hook.get_first(
                """
                SELECT payload
                FROM bronze.products_raw
                WHERE execution_date = %s AND source_system = %s
                """,
                parameters=(execution_date, SOURCE_SYSTEM),
            )
            if not raw or not raw[0]:
                raise ValueError("Bronze products_raw vazio para a data lógica.")
            products = raw[0] if isinstance(raw[0], list) else json.loads(raw[0])

            upsert = """
                INSERT INTO silver.products (
                    product_id, title, price, description, category, image_url,
                    rating_rate, rating_count, execution_date, loaded_at
                ) VALUES (
                    %(product_id)s, %(title)s, %(price)s, %(description)s,
                    %(category)s, %(image_url)s, %(rating_rate)s, %(rating_count)s,
                    %(execution_date)s, NOW()
                )
                ON CONFLICT (product_id, execution_date) DO UPDATE SET
                    title        = EXCLUDED.title,
                    price        = EXCLUDED.price,
                    description  = EXCLUDED.description,
                    category     = EXCLUDED.category,
                    image_url    = EXCLUDED.image_url,
                    rating_rate  = EXCLUDED.rating_rate,
                    rating_count = EXCLUDED.rating_count,
                    loaded_at    = NOW()
            """
            rows: list[dict[str, Any]] = []
            for p in products:
                if p.get("id") is None or p.get("price") is None:
                    continue
                rating = p.get("rating") or {}
                rows.append(
                    {
                        "product_id": int(p["id"]),
                        "title": str(p.get("title") or "").strip() or f"product-{p['id']}",
                        "price": round(float(p["price"]), 2),
                        "description": p.get("description"),
                        "category": str(p.get("category") or "unknown").strip().lower(),
                        "image_url": p.get("image"),
                        "rating_rate": (
                            round(float(rating["rate"]), 2)
                            if rating.get("rate") is not None
                            else None
                        ),
                        "rating_count": (
                            int(rating["count"])
                            if rating.get("count") is not None
                            else None
                        ),
                        "execution_date": execution_date,
                    }
                )
            if not rows:
                raise ValueError("Nenhum produto válido para Silver.")

            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    for row in rows:
                        cur.execute(upsert, row)
                conn.commit()
            finally:
                conn.close()

            logger.info("Silver products UPSERT: %s linhas", len(rows))
            return len(rows)

        @task(task_id="transform_carts_silver", pool=MEDALLION_POOL)
        def transform_carts_silver(
            bronze_meta: tuple[dict[str, Any], dict[str, Any]],
        ) -> int:
            execution_date = bronze_meta[1]["execution_date"]
            hook = _hook()
            raw = hook.get_first(
                """
                SELECT payload
                FROM bronze.carts_raw
                WHERE execution_date = %s AND source_system = %s
                """,
                parameters=(execution_date, SOURCE_SYSTEM),
            )
            if not raw or not raw[0]:
                raise ValueError("Bronze carts_raw vazio para a data lógica.")
            carts = raw[0] if isinstance(raw[0], list) else json.loads(raw[0])

            # Idempotência: remove itens da data lógica e reinsere o snapshot limpo
            delete_sql = """
                DELETE FROM silver.cart_items
                WHERE execution_date = %s
            """
            insert_sql = """
                INSERT INTO silver.cart_items (
                    cart_id, user_id, product_id, quantity, cart_date,
                    execution_date, loaded_at
                ) VALUES (
                    %(cart_id)s, %(user_id)s, %(product_id)s, %(quantity)s,
                    %(cart_date)s, %(execution_date)s, NOW()
                )
                ON CONFLICT (cart_id, product_id, execution_date) DO UPDATE SET
                    user_id   = EXCLUDED.user_id,
                    quantity  = EXCLUDED.quantity,
                    cart_date = EXCLUDED.cart_date,
                    loaded_at = NOW()
            """
            rows: list[dict[str, Any]] = []
            for cart in carts:
                cart_id = cart.get("id")
                user_id = cart.get("userId")
                if cart_id is None or user_id is None:
                    continue
                cart_date = None
                if cart.get("date"):
                    try:
                        cart_date = pendulum.parse(str(cart["date"])).date().isoformat()
                    except Exception:
                        cart_date = None
                for item in cart.get("products") or []:
                    pid = item.get("productId")
                    qty = item.get("quantity")
                    if pid is None or qty is None or int(qty) <= 0:
                        continue
                    rows.append(
                        {
                            "cart_id": int(cart_id),
                            "user_id": int(user_id),
                            "product_id": int(pid),
                            "quantity": int(qty),
                            "cart_date": cart_date,
                            "execution_date": execution_date,
                        }
                    )

            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(delete_sql, (execution_date,))
                    for row in rows:
                        cur.execute(insert_sql, row)
                conn.commit()
            finally:
                conn.close()

            logger.info("Silver cart_items UPSERT: %s linhas", len(rows))
            return len(rows)

        n_products = transform_products_silver(bronze_meta)
        n_carts = transform_carts_silver(bronze_meta)
        return n_products, n_carts

    # =========================================================================
    # GOLD — métricas de negócio (idempotentes)
    # =========================================================================
    @task_group(group_id="gold")
    def tg_gold(silver_counts: tuple[int, int]):
        @task(task_id="build_category_metrics", pool=MEDALLION_POOL)
        def build_category_metrics(silver_counts: tuple[int, int]) -> int:
            _ = silver_counts  # garante dependência TaskFlow
            execution_date = _logical_execution_date()
            hook = _hook()
            upsert = """
                INSERT INTO gold.category_metrics (
                    category, product_count, avg_price, min_price, max_price,
                    total_catalog_value, units_sold, estimated_revenue,
                    execution_date, loaded_at
                )
                SELECT
                    p.category,
                    COUNT(*)::INTEGER AS product_count,
                    ROUND(AVG(p.price), 2) AS avg_price,
                    ROUND(MIN(p.price), 2) AS min_price,
                    ROUND(MAX(p.price), 2) AS max_price,
                    ROUND(SUM(p.price), 2) AS total_catalog_value,
                    COALESCE(SUM(c.quantity), 0)::INTEGER AS units_sold,
                    ROUND(COALESCE(SUM(c.quantity * p.price), 0), 2) AS estimated_revenue,
                    %(execution_date)s::DATE AS execution_date,
                    NOW() AS loaded_at
                FROM silver.products p
                LEFT JOIN silver.cart_items c
                    ON c.product_id = p.product_id
                   AND c.execution_date = p.execution_date
                WHERE p.execution_date = %(execution_date)s
                GROUP BY p.category
                ON CONFLICT (category, execution_date) DO UPDATE SET
                    product_count       = EXCLUDED.product_count,
                    avg_price           = EXCLUDED.avg_price,
                    min_price           = EXCLUDED.min_price,
                    max_price           = EXCLUDED.max_price,
                    total_catalog_value = EXCLUDED.total_catalog_value,
                    units_sold          = EXCLUDED.units_sold,
                    estimated_revenue   = EXCLUDED.estimated_revenue,
                    loaded_at           = NOW()
            """
            hook.run(upsert, parameters={"execution_date": execution_date})
            count = hook.get_first(
                """
                SELECT COUNT(*) FROM gold.category_metrics
                WHERE execution_date = %s
                """,
                parameters=(execution_date,),
            )
            n = int(count[0]) if count else 0
            logger.info("Gold category_metrics: %s categorias (date=%s)", n, execution_date)
            return n

        @task(task_id="build_daily_kpis", pool=MEDALLION_POOL)
        def build_daily_kpis(category_count: int) -> dict[str, Any]:
            execution_date = _logical_execution_date()
            hook = _hook()
            source_row = hook.get_first(
                """
                SELECT source_mode FROM bronze.products_raw
                WHERE execution_date = %s AND source_system = %s
                """,
                parameters=(execution_date, SOURCE_SYSTEM),
            )
            source_mode = source_row[0] if source_row else "unknown"

            upsert = """
                INSERT INTO gold.daily_kpis (
                    execution_date, total_products, total_categories, total_carts,
                    total_units_sold, estimated_revenue, avg_ticket_estimate,
                    source_mode, loaded_at
                )
                SELECT
                    %(execution_date)s::DATE,
                    (SELECT COUNT(*) FROM silver.products
                     WHERE execution_date = %(execution_date)s),
                    (SELECT COUNT(DISTINCT category) FROM silver.products
                     WHERE execution_date = %(execution_date)s),
                    (SELECT COUNT(DISTINCT cart_id) FROM silver.cart_items
                     WHERE execution_date = %(execution_date)s),
                    (SELECT COALESCE(SUM(quantity), 0) FROM silver.cart_items
                     WHERE execution_date = %(execution_date)s),
                    (SELECT ROUND(COALESCE(SUM(c.quantity * p.price), 0), 2)
                     FROM silver.cart_items c
                     JOIN silver.products p
                       ON p.product_id = c.product_id
                      AND p.execution_date = c.execution_date
                     WHERE c.execution_date = %(execution_date)s),
                    CASE
                        WHEN (SELECT COUNT(DISTINCT cart_id) FROM silver.cart_items
                              WHERE execution_date = %(execution_date)s) = 0 THEN 0
                        ELSE ROUND(
                            (SELECT COALESCE(SUM(c.quantity * p.price), 0)
                             FROM silver.cart_items c
                             JOIN silver.products p
                               ON p.product_id = c.product_id
                              AND p.execution_date = c.execution_date
                             WHERE c.execution_date = %(execution_date)s)
                            /
                            (SELECT COUNT(DISTINCT cart_id) FROM silver.cart_items
                             WHERE execution_date = %(execution_date)s),
                            2
                        )
                    END,
                    %(source_mode)s,
                    NOW()
                ON CONFLICT (execution_date) DO UPDATE SET
                    total_products      = EXCLUDED.total_products,
                    total_categories    = EXCLUDED.total_categories,
                    total_carts         = EXCLUDED.total_carts,
                    total_units_sold    = EXCLUDED.total_units_sold,
                    estimated_revenue   = EXCLUDED.estimated_revenue,
                    avg_ticket_estimate = EXCLUDED.avg_ticket_estimate,
                    source_mode         = EXCLUDED.source_mode,
                    loaded_at           = NOW()
            """
            hook.run(
                upsert,
                parameters={
                    "execution_date": execution_date,
                    "source_mode": source_mode,
                },
            )
            row = hook.get_first(
                """
                SELECT total_products, total_categories, total_carts,
                       total_units_sold, estimated_revenue, avg_ticket_estimate,
                       source_mode
                FROM gold.daily_kpis
                WHERE execution_date = %s
                """,
                parameters=(execution_date,),
            )
            result = {
                "execution_date": execution_date,
                "categories_built": category_count,
                "total_products": int(row[0]),
                "total_categories": int(row[1]),
                "total_carts": int(row[2]),
                "total_units_sold": int(row[3]),
                "estimated_revenue": float(row[4]),
                "avg_ticket_estimate": float(row[5]),
                "source_mode": row[6],
            }
            logger.info("Gold daily_kpis: %s", result)
            return result

        cats = build_category_metrics(silver_counts)
        return build_daily_kpis(cats)

    bronze_out = tg_bronze()
    silver_out = tg_silver(bronze_out)
    tg_gold(silver_out)


medallion_ecommerce_pipeline()
