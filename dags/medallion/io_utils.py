"""Utilitários de ingestão: FakeStore API com fallback local (seed)."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import requests

logger = logging.getLogger(__name__)

FAKESTORE_PRODUCTS_URL = "https://fakestoreapi.com/products"
FAKESTORE_CARTS_URL = "https://fakestoreapi.com/carts"

# Caminhos montados no container (docker-compose) e no host
SEED_DIR_CANDIDATES = [
    Path("/opt/airflow/data/seed"),
    Path(__file__).resolve().parents[2] / "data" / "seed",
]


def _seed_dir() -> Path:
    for candidate in SEED_DIR_CANDIDATES:
        if candidate.is_dir():
            return candidate
    raise FileNotFoundError(
        "Pasta data/seed não encontrada. Esperado em /opt/airflow/data/seed."
    )


def load_seed(filename: str) -> list[dict[str, Any]]:
    path = _seed_dir() / filename
    with path.open(encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, list) or not data:
        raise ValueError(f"Seed inválido ou vazio: {path}")
    return data


def fetch_json_with_fallback(
    url: str,
    seed_filename: str,
    timeout: int = 20,
) -> tuple[list[dict[str, Any]], str]:
    """
    Tenta a API pública; em falha (rede/offline), usa seed local.

    Returns:
        (payload, source_mode) onde source_mode é 'api' ou 'seed'.
    """
    try:
        logger.info("GET %s", url)
        response = requests.get(
            url,
            timeout=timeout,
            headers={
                "Accept": "application/json",
                "User-Agent": "MedallionAirflow/1.0 (+trabalho-final)",
            },
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, list) or not payload:
            raise ValueError(f"Resposta inválida de {url}")
        logger.info("API OK: %s itens de %s", len(payload), url)
        return payload, "api"
    except Exception as exc:
        logger.warning(
            "API indisponível (%s). Usando seed local %s.",
            exc,
            seed_filename,
        )
        return load_seed(seed_filename), "seed"
