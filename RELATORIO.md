# Relatório de Execução — Airflow Distribuído (CeleryExecutor)

**Atividade 02 — Calango Investimentos**

Ingestão paralela de **Users / Products / Carts** (FakeStore API) com Airflow
distribuído (CeleryExecutor), workers escaláveis e monitoramento no Flower.

> 📄 Versão em **PDF** (formal, com as imagens embutidas): [`RELATORIO.pdf`](RELATORIO.pdf)
> · Fonte HTML: [`relatorio/RELATORIO.html`](relatorio/RELATORIO.html)

Stack: Apache Airflow 2.10.5 · CeleryExecutor · Redis (broker) · PostgreSQL ·
Flower · TaskFlow API · timezone `America/Sao_Paulo`.

---

## Etapa 1 — Carregamento dos serviços (3 workers)

```bash
docker compose up -d --build
docker compose ps
```
```
SERVICE             STATUS                    PORTS
airflow-scheduler   Up 31 seconds (healthy)   8080/tcp
airflow-triggerer   Up 31 seconds (healthy)   8080/tcp
airflow-webserver   Up 31 seconds (healthy)   0.0.0.0:8080->8080/tcp
airflow-worker      Up 31 seconds (healthy)   8080/tcp
airflow-worker      Up 31 seconds (healthy)   8080/tcp
airflow-worker      Up 31 seconds (healthy)   8080/tcp
flower              Up 31 seconds (healthy)   0.0.0.0:5555->5555/tcp
postgres            Up 46 seconds (healthy)   5432/tcp
redis               Up 46 seconds (healthy)   6379/tcp
```
✓ postgres, redis, webserver, scheduler, triggerer, flower e os **3 workers** de pé.

---

## Etapa 2 — Airflow UI: grafo de execução do DAG

DAG `marketplace_ingestion` (TaskFlow) com **3 ramificações independentes**
`fetch_* → load_*` executadas **em paralelo** pelos workers.

```
fetch_users    | success      load_users    | success
fetch_products | success      load_products | success
fetch_carts    | success      load_carts    | success

    t     | count      (dados gravados no banco "marketplace")
----------+-------
 users    |    10
 products |    20
 carts    |     7
```

![Airflow Graph](relatorio/airflow_graph.png)

*Figura 1 — Airflow UI › DAG `marketplace_ingestion` › aba Graph: as 3 ramificações
paralelas (fetch → load) concluídas com **success**.*

---

## Etapa 3 — Flower: 3 workers ativos

```bash
celery -A airflow.providers.celery.executors.celery_executor.app inspect ping
```
```
-> celery@6c83c3c3ccaa: OK -> pong
-> celery@b59a67729c5a: OK -> pong
-> celery@c28e003978c9: OK -> pong
```

![Flower 3 workers](relatorio/flower_3workers.png)

*Figura 2 — Flower (http://localhost:5555): **3 workers Online** (“Showing 1 to 3 of 3 workers”).*

---

## Etapa 4 — Interromper e destruir os workers

```bash
docker compose rm -sf airflow-worker
```
```
Container airflow-distribuido-airflow-worker-1  Removed
Container airflow-distribuido-airflow-worker-2  Removed
Container airflow-distribuido-airflow-worker-3  Removed

SERVICE             STATUS
airflow-scheduler   Up 2 minutes (healthy)
airflow-triggerer   Up 2 minutes (healthy)
airflow-webserver   Up 2 minutes (healthy)
flower              Up 2 minutes (healthy)
postgres            Up 2 minutes (healthy)
redis               Up 2 minutes (healthy)
workers ativos: 0
```
✓ **0 workers**; os demais serviços seguem no ar.

---

## Etapa 5 — Workers dinâmicos: subir com 5 workers

O número de workers é dinâmico via `--scale` (sobrepõe o valor fixo do compose),
sem editar arquivos.

```bash
docker compose up -d --scale airflow-worker=5
celery ... inspect ping
```
```
-> celery@5eefd2e831c2: OK -> pong
-> celery@cd35bff47f40: OK -> pong
-> celery@02528a851c57: OK -> pong
-> celery@ba65080331f2: OK -> pong
-> celery@85975ec191a1: OK -> pong
workers ativos (containers): 5
```
✓ **5 workers** registrados no Celery.

---

## Etapa 6 — Reduzir para 2 workers sem derrubar os serviços

```bash
docker compose up -d --scale airflow-worker=2
```
Serviços não-worker com o **mesmo uptime** antes e depois ⇒ **não** foram recriados:
```
ANTES:                          DEPOIS:
airflow-scheduler  Up 3 minutes  airflow-scheduler  Up 3 minutes
airflow-webserver  Up 3 minutes  airflow-webserver  Up 3 minutes
airflow-triggerer  Up 3 minutes  airflow-triggerer  Up 3 minutes
flower             Up 3 minutes  flower             Up 3 minutes
postgres           Up 3 minutes  postgres           Up 3 minutes
redis              Up 3 minutes  redis              Up 3 minutes
                                 airflow-worker     Up 57 seconds (healthy)
                                 airflow-worker     Up 57 seconds (healthy)
                                 workers ativos: 2
```
✓ Escala reduzida de 5 → **2 workers** **sem downtime**.

---

## Conclusão

| Requisito | Evidência |
|---|---|
| Captura paralela de Users / Products / Carts | Etapa 2 (graph + tasks success) |
| Gravação no banco de dados | Etapa 2 (users=10, products=20, carts=7) |
| Estrutura distribuída com CeleryExecutor | Etapas 1 e 3 (redis + workers + Flower) |
| 3 workers (fixos) | Etapas 1 e 3 |
| Interromper e destruir os workers | Etapa 4 |
| Workers dinâmicos (5) | Etapa 5 |
| Reduzir para 2 sem derrubar os serviços | Etapa 6 |
| Flower — workers ativos | Figura 2 |
