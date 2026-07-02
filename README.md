# Airflow Distribuído (CeleryExecutor) — Calango Investimentos

Pipeline **Apache Airflow** com **execução distribuída (CeleryExecutor)** que
coleta, **em paralelo**, os 3 tipos de dados da
[FakeStore API](https://fakestoreapi.com/docs) — **Users**, **Products** e
**Carts (Vendas)** — e grava cada um em uma tabela no **PostgreSQL**. Os workers
Celery são **escaláveis** (3 fixos → 5 → 2, sem derrubar os serviços) e
monitorados pelo **Flower**.

## 🌐 URLs

| Serviço | URL | Login |
|---|---|---|
| Airflow UI | http://localhost:8080 | `airflow` / `airflow` |
| Flower (workers Celery) | http://localhost:5555 | — |

---

## 🏛️ Arquitetura

```
                 ┌───────────── Airflow (CeleryExecutor) ─────────────┐
   FakeStore API │  webserver   scheduler   triggerer     flower(UI)  │
      │          │      │           │                        ▲        │
      ▼          │      │      enfileira tasks                │ monitora
  fetch_* ──▶ load_*    │           ▼                         │        │
                 │   redis (broker) ──▶  worker×N  ───────────┘        │
                 └───────────────────────────┬────────────────────────┘
                                             ▼
                              PostgreSQL (banco "marketplace")
                              ├─ users     (JSONB, upsert por id)
                              ├─ products  (JSONB, upsert por id)
                              └─ carts     (JSONB, upsert por id)
```

| Serviço | Papel |
|---|---|
| `postgres` | Metadados do Airflow **+** banco analítico `marketplace` |
| `redis` | **Broker** do Celery (fila de tasks) |
| `airflow-webserver` | UI (porta 8080) |
| `airflow-scheduler` | Agenda e enfileira as tasks |
| `airflow-worker` | **Workers Celery** (executam as tasks) — **escaláveis** |
| `airflow-triggerer` | Suporte a tasks deferíveis |
| `flower` | UI de monitoramento dos workers (porta 5555) |

O grafo do DAG tem **3 ramificações independentes** (`fetch_* → load_*`) que
rodam **em paralelo**; o CeleryExecutor as distribui entre os workers.

---

## 🚀 Como rodar (3 workers — padrão)

```bash
docker compose up -d --build          # sobe tudo com 3 workers (AIRFLOW_WORKERS=3)
docker compose ps                     # confira os 3 airflow-worker
```
- Airflow: http://localhost:8080 (`airflow`/`airflow`) — o DAG `marketplace_ingestion`
  já vem despausado; dispare no botão ▶️ (*Trigger DAG*).
- Flower: http://localhost:5555 — mostra os 3 workers ativos.

Conferir os dados gravados:
```bash
docker compose exec postgres psql -U airflow -d marketplace \
  -c "SELECT 'users' t, count(*) FROM users
      UNION ALL SELECT 'products', count(*) FROM products
      UNION ALL SELECT 'carts', count(*) FROM carts;"
```

---

## 📈 Escalar os workers (dinâmico)

O nº de workers é dinâmico via a flag `--scale` (não precisa editar arquivos):

```bash
# Interromper e DESTRUIR os workers (mantém os demais serviços de pé):
docker compose rm -sf airflow-worker          # stop + remove os workers

# Subir com 5 workers:
docker compose up -d --scale airflow-worker=5

# Sem derrubar os serviços, diminuir para 2 workers:
docker compose up -d --scale airflow-worker=2
```

Verifique o nº de workers ativos:
```bash
docker compose ps airflow-worker                       # containers
curl -s http://localhost:5555/api/workers | jq keys    # via API do Flower
```

> **Fixo vs dinâmico:** o padrão `AIRFLOW_WORKERS=3` (em `.env`, usado em
> `deploy.replicas`) fixa 3 workers no `up`. A flag `--scale` **sobrepõe** esse
> valor em tempo de execução, permitindo escalar/reduzir sem editar o compose.

---

## ✅ Mapa dos requisitos × implementação

| Requisito | Onde / Como |
|---|---|
| Capturar **Users / Products / Carts** | `fetch_users` / `fetch_products` / `fetch_carts` (`GET /users,/products,/carts`) |
| **Paralelizar** a captura | 3 ramificações independentes `fetch_* → load_*` |
| **CeleryExecutor** distribuído | `AIRFLOW__CORE__EXECUTOR=CeleryExecutor` + `redis` (broker) + `airflow-worker` |
| **3 workers** fixos | `deploy.replicas: ${AIRFLOW_WORKERS:-3}` |
| Interromper e **destruir** workers | `docker compose rm -sf airflow-worker` |
| Workers **dinâmicos** / **5** / **2** | `docker compose up -d --scale airflow-worker=N` |
| **TaskFlow API** (`@dag`/`@task`) | `dags/marketplace_ingestion.py` |
| **XComs via `return`** (dados pequenos) | as tasks `fetch_*` retornam listas pequenas consumidas pelas `load_*` |
| **Timezone America/Sao_Paulo** + `start_date` + `catchup=False` | decorador `@dag(...)` com `pendulum` |
| **Flower** (workers ativos) | serviço `flower` em http://localhost:5555 |

---

## 📦 Estrutura

```
.
├── docker-compose.yml          # postgres, redis, webserver, scheduler,
│                               # worker (escalável), triggerer, flower, init
├── Dockerfile                  # imagem Airflow 2.10.5 + providers-postgres + requests
├── dags/
│   └── marketplace_ingestion.py
├── scripts/
│   └── init-marketplace-db.sql # cria o banco "marketplace" e as 3 tabelas
├── .env                        # portas, UID e nº de workers
└── RELATORIO.md                # relatório com as evidências de execução
```

## 🧹 Encerrar

```bash
docker compose down        # para os containers (mantém dados)
docker compose down -v     # remove também os volumes (dados + logs)
```
