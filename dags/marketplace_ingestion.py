"""
Ingestão do Marketplace — Calango Investimentos (Airflow Distribuído / Celery)
=============================================================================

Pipeline (TaskFlow API) que coleta, **em paralelo**, os 3 tipos de dados da
FakeStore API — **Users**, **Products** e **Carts (Vendas)** — e grava cada um
em sua tabela no PostgreSQL.

Como as 3 ramificações (fetch → load) são independentes, o **CeleryExecutor**
distribui as tasks entre os workers, demonstrando a execução distribuída.

    fetch_users    -> load_users
    fetch_products -> load_products     (as 3 ramificações rodam em paralelo)
    fetch_carts    -> load_carts
"""
from __future__ import annotations

import json
import logging
from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import Json

log = logging.getLogger(__name__)

FAKESTORE_URL = "https://fakestoreapi.com"
POSTGRES_CONN_ID = "postgres_marketplace"
LOCAL_TZ = pendulum.timezone("America/Sao_Paulo")


def _fetch(endpoint: str) -> list[dict]:
    """Coleta uma coleção da FakeStore API e devolve a lista (payload pequeno)."""
    resp = requests.get(f"{FAKESTORE_URL}/{endpoint}", timeout=30)
    resp.raise_for_status()
    dados = resp.json()
    if not isinstance(dados, list) or not dados:
        raise ValueError(f"A API retornou payload vazio/invalido para /{endpoint}")
    log.info("Coletados %d registros de /%s", len(dados), endpoint)
    return dados


def _upsert(tabela: str, registros: list[dict]) -> int:
    """Grava os registros de forma idempotente (UPSERT por id)."""
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    sql = f"""
        INSERT INTO {tabela} (id, data, ingested_at)
        VALUES (%s, %s, now())
        ON CONFLICT (id) DO UPDATE SET
            data = EXCLUDED.data,
            ingested_at = now();
    """
    params = [(reg["id"], Json(reg)) for reg in registros]
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.executemany(sql, params)
        conn.commit()
    finally:
        conn.close()
    log.info("Gravados/atualizados %d registros em '%s'", len(params), tabela)
    return len(params)


@dag(
    dag_id="marketplace_ingestion",
    description="Coleta paralela de Users/Products/Carts da FakeStore e grava no PostgreSQL (Celery).",
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz=LOCAL_TZ),  # timezone ancorado
    catchup=False,
    default_args={
        "owner": "data-team",
        "retries": 3,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=2),
    },
    tags=["calango", "marketplace", "celery", "fakestore"],
    doc_md=__doc__,
)
def marketplace_ingestion():

    # ---------------------- Captura (paralela) ---------------------- #
    @task
    def fetch_users() -> list[dict]:
        return _fetch("users")

    @task
    def fetch_products() -> list[dict]:
        return _fetch("products")

    @task
    def fetch_carts() -> list[dict]:
        return _fetch("carts")

    # ------------------------ Carga no banco ------------------------ #
    @task
    def load_users(registros: list[dict]) -> int:
        return _upsert("users", registros)

    @task
    def load_products(registros: list[dict]) -> int:
        return _upsert("products", registros)

    @task
    def load_carts(registros: list[dict]) -> int:
        return _upsert("carts", registros)

    # 3 ramificações independentes -> executadas em paralelo pelos workers Celery.
    load_users(fetch_users())
    load_products(fetch_products())
    load_carts(fetch_carts())


dag = marketplace_ingestion()
