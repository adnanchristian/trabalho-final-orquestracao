# Trabalho Final — Orquestração de Workflow

**Arquitetura Medalhão (Bronze → Silver → Gold) com Apache Airflow**

| Item | Valor |
|------|--------|
| Autor | Adnan Christian |
| Matrícula | 1693571 |
| Tema | 4.2 Arquitetura Medalhão |
| Orquestrador | Apache Airflow 2.9.3 |
| Domínio | Analytics e-commerce (FakeStore API + seed offline) |
| DAG ID | `medallion_ecommerce_pipeline` |
| Schedule | `0 7 * * *` (07:00 America/Sao_Paulo) |
| UI | http://localhost:8088 — usuário `airflow` / senha `airflow` |

---

## Vídeo e acesso

O vídeo está não listado no YouTube e abre por este link: https://youtu.be/tloejCQcEZo

A UI local é http://localhost:8088 com usuário `airflow` e senha `airflow`, depois de `docker compose up -d`.

---

## 1. Problema

Times de e-commerce precisam de um panorama diário confiável do catálogo e das vendas estimadas (carrinhos). Scripts manuais ou cron soltos falham em:

- **Observabilidade** — difícil saber o que rodou, falhou ou atrasou
- **Reprocessamento** — reexecutar o dia gera linhas duplicadas
- **Resiliência** — API fora do ar derruba o pipeline inteiro
- **Governança de camadas** — misturar bruto, limpo e KPI na mesma tabela

Este projeto resolve isso com um pipeline orquestrado em **Apache Airflow**, persistindo em **PostgreSQL** nas camadas **Bronze → Silver → Gold**.

---

## 2. Arquitetura

```
 FakeStore API  ──┐
                  ├──► BRONZE (JSON bruto) ──► SILVER (tipado) ──► GOLD (KPIs)
 data/seed/*.json ┘         │                      │                  │
                    products_raw            products             category_metrics
                    carts_raw               cart_items           daily_kpis
```

| Camada | Conteúdo | Estratégia |
|--------|----------|------------|
| **Bronze** | Payload JSON + `source_mode` (`api` \| `seed`) | UPSERT por `(execution_date, source_system)` |
| **Silver** | Produtos e itens de carrinho tipados | UPSERT / delete+reload por data lógica |
| **Gold** | Métricas por categoria + KPIs diários | UPSERT — **re-run não duplica** |

### Topologia do DAG

```
bronze.ingest_products_bronze ─┐
                               ├─► silver.transform_* ─► gold.build_*
bronze.ingest_carts_bronze ────┘
```

Tasks modulares em `TaskGroup`s (`bronze`, `silver`, `gold`), com pool `medallion_pool` (3 slots).

---

## 3. Ferramentas e justificativa

| Ferramenta | Por quê |
|------------|---------|
| **Apache Airflow** | Orquestração com schedule, retries, UI, connections, pools — requisito do tema |
| **Docker Compose** | Stack reprodutível (webserver + scheduler + Postgres) em um comando |
| **PostgreSQL 15** | Metadados do Airflow + base analítica `medallion_analytics` (schemas `bronze`/`silver`/`gold`) |
| **FakeStore API** | Fonte pública realista de produtos/carrinhos; **seed local** garante demo offline |
| **TaskFlow API** | Tasks Python tipadas, XCom implícito, leitura clara do fluxo |

---

## 4. Como subir do zero (Windows)

### Pré-requisitos

- Docker Desktop rodando (engine Linux)
- Portas livres: **8088** (Airflow UI no host) e **5432** (Postgres).  
  > Nota: a UI escuta na porta **8088** do host (`8088:8080`) para não conflitar com outros serviços locais (ex.: k3d em 8080).

### Comandos exatos

```powershell
cd $env:USERPROFILE\Documents\trabalho-final-orquestracao

# 1. Ambiente
copy .env.example .env

# 2. Subir stack (build + Postgres + init + webserver + scheduler + bootstrap)
docker compose up --build -d

# 3. Acompanhar até healthy
docker compose ps
docker compose logs -f airflow-bootstrap
```

Aguarde o bootstrap criar a Connection `medallion_analytics`, o pool e despausar o DAG.

### Disparar o DAG

```powershell
# Trigger manual (primeira execução)
docker compose exec airflow-scheduler airflow dags trigger medallion_ecommerce_pipeline

# Acompanhar estado
docker compose exec airflow-scheduler airflow dags list-runs -d medallion_ecommerce_pipeline -o table
```

Ou pela UI: http://localhost:8088 → DAG `medallion_ecommerce_pipeline` → **Trigger DAG**.

### Consultar Gold

```powershell
docker compose exec postgres psql -U airflow -d medallion_analytics -c "SELECT * FROM gold.daily_kpis;"
docker compose exec postgres psql -U airflow -d medallion_analytics -c "SELECT * FROM gold.category_metrics ORDER BY category;"
```

### Parar / limpar

```powershell
docker compose down          # para containers
docker compose down -v       # também remove o volume do Postgres
```

---

## 5. Decisões técnicas

1. **Medalhão em schemas Postgres** — `bronze` / `silver` / `gold` no mesmo banco analítico, sem misturar com metadados do Airflow (`airflow` DB).
2. **Idempotência por data lógica** — chaves únicas + `ON CONFLICT DO UPDATE`. Reprocessar o mesmo dia atualiza métricas; **não cria linhas extras** em Gold.
3. **Fallback seed** — se `fakestoreapi.com` falhar (timeout/offline), o pipeline lê `data/seed/products.json` e `carts.json` e grava `source_mode='seed'`.
4. **Retries com backoff** nas tasks de ingestão Bronze (3 tentativas + exponential backoff).
5. **LocalExecutor** — suficiente para entrega individual e demo em uma máquina; evita complexidade de Celery/Redis.
6. **catchup=False** — evita backfill acidental na primeira subida.
7. **Pool `medallion_pool`** — limita concorrência e demonstra controle de recursos no Airflow.

### Como a idempotência é verificada

1. Rode o DAG uma vez e anote `COUNT(*)` em `gold.daily_kpis` e `gold.category_metrics`.
2. Dispare o DAG de novo (mesmo dia lógico / clear + re-run).
3. Contagens por chave única **permanecem iguais**; apenas `loaded_at` muda.

```powershell
docker compose exec airflow-scheduler bash /opt/airflow/scripts/verify_idempotency.sh
```

---

## 6. Observabilidade (Airflow UI)

- **Graph / Grid**: fluxo Bronze → Silver → Gold e status por task
- **Task logs**: modo `api` vs `seed`, contagens, alertas simulados
- **Connections**: `medallion_analytics` → Postgres analítico
- **Pools**: `medallion_pool` (3 slots)

---

## 7. Estrutura do repositório

```
trabalho-final-orquestracao/
├── dags/
│   ├── medallion_ecommerce_pipeline.py   # DAG principal
│   └── medallion/io_utils.py             # API + seed
├── data/seed/                            # Fallback offline
├── sql/init.sql                          # Schemas bronze/silver/gold
├── scripts/init_airflow.sh               # Connection + pool + unpause
├── pitch/                                # Slides + roteiro Clipchamp
├── docker-compose.yml
├── Dockerfile
└── README.md
```

---

## 8. Pitch (gravação)

Arquivos em `pitch/`:

- `apresentacao-medallion.pptx` — slides curtos
- `roteiro-clipchamp.txt` — teleprompter em 6 partes, para colar uma de cada vez
- `como-gravar.md` — ordem das telas e rolagem automática do Clipchamp

Roteiro de demo sugerido: `docker compose up` → UI http://localhost:8088 → trigger DAG → consulta `gold.daily_kpis`.

---

## 9. Autor

Adnan Christian — matrícula **1693571**  
Trabalho final individual — Orquestração de Workflow.
