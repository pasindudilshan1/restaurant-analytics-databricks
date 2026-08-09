# End-to-End Restaurant Analytics Platform on Databricks

[![GitHub](https://img.shields.io/badge/GitHub-Repository-181717?logo=github)](https://github.com/pasindudilshan1/restaurant-analytics-databricks)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Project-0A66C2?logo=linkedin)](https://www.linkedin.com/in/pasindu-premarathna-22888b314/details/projects/)
[![Databricks](https://img.shields.io/badge/Built%20on-Databricks-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)

> 🔗 **Project links:** [GitHub repository](https://github.com/pasindudilshan1/restaurant-analytics-databricks) · [LinkedIn project](https://www.linkedin.com/in/pasindu-premarathna-22888b314/details/projects/)

A complete, production-style **data + AI + BI** project built entirely inside the Databricks
Data Intelligence Platform. It models a large Indian restaurant chain operating across **five
locations in the UAE** (2 in Abu Dhabi, 2 in Dubai, 1 in Sharjah) with **500 customers**,
**~8,000 historical orders**, live streaming orders, and thousands of reviews.

Everything — ingestion, transformation, AI-powered sentiment analysis, orchestration, and
dashboards — lives on **one platform**: your data, AI, and BI together, governed by Unity Catalog
and stored on Delta Lake. No Tableau, no Power BI, no glue code for change data capture.

---

## Architecture at a glance

![End-to-end project architecture on Databricks](projects/databricks-e2e-project/diagrams/project_architecture.png)

Read the diagram **left → right**. Every table lives inside **one Unity Catalog** on **Delta Lake**
(the blue band along the bottom), is built by **Spark Declarative Pipelines**, and is queried with
**Databricks SQL** (the two red bands):

- **Data Ingestion** — two sources feed the lakehouse. `streaming.orders` arrives through
  **Azure Event Hub** (Kafka surface); the batch entities (`customers`, `restaurants`,
  `menu_items`, `historical_orders`, `reviews`) live in **Azure SQL Database** and are pulled in by
  **Lakeflow Connect** with change data capture.
- **Bronze** — raw landing zone: `01_bronze.orders` (live stream **+** a one-time historical load),
  `01_bronze.historical_orders`, and `01_bronze.reviews`.
- **Silver** — the cleaned, typed **star schema**: facts `fact_orders`, `fact_order_items`,
  `fact_reviews` and dimensions `dim_customer`, `dim_restaurants`, `dim_menu_items`. `fact_reviews`
  is enriched with **Mosaic AI** sentiment + issue analysis.
- **Gold** — pre-aggregated, dashboard-ready marts: `d_sales_summary`, `d_customer_360`, and
  `d_restaurant_reviews`, which power the two AI/BI dashboards on the right.

See the [**Screenshots**](#screenshots) section below for the real Azure resources, Unity Catalog,
pipelines, and dashboards captured while the platform was running.

---

## What this project demonstrates

- **Two real data sources**
  - **Azure SQL Database** — customers, restaurants, menus, historical orders, reviews (batch).
  - **Azure Event Hub** — real-time streaming orders, mimicking a live POS system emitting a new
    order every few seconds (via the Kafka-compatible surface).
- **Two ingestion methods**
  - **Lakeflow Connect** — managed **CDC** ingestion from SQL Server into the bronze and silver
    layers. Inserts/updates at the source flow into Databricks automatically, no custom code.
  - **Spark Declarative Pipelines (SDP)** — stream orders from Event Hub into bronze, plus a
    one-time historical load so downstream analytics see the full picture.
- **Medallion architecture** on **Unity Catalog** — `landing` → `bronze` → `silver` → `gold`.
- **Star-schema data model** in silver — 3 fact tables + 3 dimension tables.
- **AI in your transformation** — **Mosaic AI** `ai_query()` runs sentiment analysis and issue
  categorization on review text, directly in SQL.
- **Orchestration** with **Databricks Workflows** (a daily master job).
- **Two production dashboards** built with **Databricks AI/BI**.

---

## Architecture — data flow (text view)

```text
                 ┌──────────────────────┐        ┌───────────────────────────┐
   Live POS ───▶ │  Azure Event Hub     │        │  Azure SQL Database        │ ◀── Synthetic
   (orders)      │  (Kafka surface)     │        │  (customers, restaurants,  │     CSV seed
                 └──────────┬───────────┘        │  menus, orders, reviews)   │     (DataGrip)
                            │                    └─────────────┬──────────────┘
             Spark Declarative Pipeline                 Lakeflow Connect (CDC)
                            │                                  │
                            ▼                                  ▼
   ┌──────────────────────────────────────────────────────────────────────────────┐
   │                          UNITY CATALOG  (Delta Lake)                           │
   │                                                                                │
   │   00_landing  ──▶  01_bronze  ──▶  02_silver  ──▶  03_gold                     │
   │                    raw tables      star schema      aggregated marts           │
   │                                    + Mosaic AI       (materialized views)      │
   └──────────────────────────────────────────────────────────────────────────────┘
                            │                                  │
                            ▼                                  ▼
                Databricks Workflows (orchestration)   Databricks AI/BI Dashboards
```

---

## Medallion layers

| Schema        | Purpose                                                                                 |
|---------------|-----------------------------------------------------------------------------------------|
| `00_landing`  | Lakeflow Connect ingestion-gateway staging area (Unity Catalog volume).                 |
| `01_bronze`   | Raw ingested data — streaming `orders` (Event Hub + historical load), `reviews`.        |
| `02_silver`   | Cleaned, typed, enriched **star schema** with data-quality expectations.                |
| `03_gold`     | Pre-aggregated, dashboard-ready **materialized views**.                                 |

### Silver — star schema (data model)

**Fact tables**
- `fact_orders` — order-level grain, enriched with `order_hour`, `day_of_week`, `is_weekend`,
  `item_count`, etc. Includes 8 data-quality expectations (`@dp.expect_all_or_drop`).
- `fact_order_items` — item-level grain (order item arrays exploded into rows) for product analysis.
- `fact_reviews` — reviews enriched with **AI sentiment + issue categorization** via `ai_query()`.

**Dimension tables** (ingested via Lakeflow Connect CDC)
- `dim_customers`, `dim_restaurants`, `dim_menu_items`

**Relationships:** one order → many order items; one restaurant → many orders; one customer → many
orders; one order → one review; one restaurant → many menu items.

### Gold — consumption marts (materialized views)
- `d_sales_summary` — daily KPIs: total orders, revenue, AOV, unique customers/restaurants,
  dine-in / takeaway / delivery splits (partitioned by `order_date`).
- `d_restaurant_reviews` — per-restaurant rating counts (5→1★) and sentiment counts.
- `d_customer_360` — single-view customer profile: lifetime spend, loyalty tier, favorite
  restaurant/item, average rating given, VIP flag, and more.

---

## AI-powered review analysis (Mosaic AI)

`fact_reviews` calls a Mosaic AI model endpoint from SQL using `ai_query()`. Each review's text is
sent with a structured prompt that returns a JSON object containing:

- **sentiment** — `positive` / `neutral` / `negative`
- **issue flags + reasons** — delivery, food quality, pricing, portion size

The JSON is parsed with `get_json_object()` into typed columns, then guarded with SQL
`CONSTRAINT ... ON VIOLATION DROP ROW` expectations.

---

## Dashboards (Databricks AI/BI)

**1. Chain Performance Dashboard** — *filter by date range*
Total orders · total revenue · active customers · AOV · unique customers · daily sales trend ·
top 10 selling items · order volume by day of week · peak-hour heatmap · revenue by order type ·
revenue by food category.

**2. Review Insights Dashboard** — *filter by restaurant*
Total reviews · avg rating · city · positive/neutral/negative counts · sentiment trend over time ·
ratings distribution · issue categorization (delivery / food quality / pricing / portion size) ·
recent positive & negative review feeds.

> See [`projects/databricks-e2e-project/dashboard_metrics.md`](projects/databricks-e2e-project/dashboard_metrics.md)
> for the full metric list.

---

## Orchestration

A **Workflow (`workflow_daily_master`)** chains the pipelines:

```text
Event Hub ingestion  ──▶  Silver transformation  ──▶  Gold transformation
```

The streaming ingestion can run continuously; the silver and gold transformations run together as a
daily master job. SDP automatically resolves dependencies, handles retries, checkpointing,
incremental processing, and CDC/SCD via its `apply_changes` (auto-CDC) flow.

---

## Screenshots

Proof of the platform running end-to-end — full-size images live in the [`Output/`](Output/) folder.

### Azure resources

A single resource group holds the whole footprint — an **Event Hubs namespace**, an **Azure SQL
server + database**, and the **Azure Databricks** workspace — so everything can be torn down together
when you're done.

![Azure resource groups](Output/Resource%20groups.png)

![Project resource group contents](Output/resources.png)

### Compute cost control

A custom **minimal compute policy** pins the Lakeflow Connect ingestion-gateway cluster to a single
worker (instead of auto-scaling to five) to keep the bill low.

![Minimal compute policy](Output/Policy.png)

### Unity Catalog — medallion schemas

The `rg_dbxproject1` catalog with the four medallion schemas: `00_landing`, `01_bronze`,
`02_silver`, and `03_gold`.

![Unity Catalog with medallion schemas](Output/Catalog.png)

### Pipelines & orchestration

All Jobs & Pipelines — Lakeflow Connect ingestion gateways (continuous), bronze/silver ingestion,
the silver/gold transformations, and the Event Hub streaming pipeline.

![Jobs and pipelines list](Output/pipelines.png)

The daily master **Workflow** chains streaming ingestion → silver → gold:

![Daily master workflow DAG](Output/final%20pipeline.png)

Run history across the jobs and pipelines:

![Pipeline and job run history](Output/runs.png)

### Chain performance dashboard

Total orders (8.03K), revenue (1.42M), active customers (500), daily sales trend, top-selling items,
a peak-hour heatmap, and order volume by day of week — all built with Databricks AI/BI.

![Chain performance dashboard](Output/ashboard.png)

---

## Repository structure

```text
.
├── projects/
│   └── databricks-e2e-project/          # ⭐ the flagship end-to-end project (this README)
│       ├── 00_synthetic_data/           # data generators, seed CSVs, Azure SQL setup + CDC scripts
│       │   ├── 00_sql_db.py             # restaurants + menu items
│       │   ├── 01_historical_orders.py  # ~8k orders over the last 6 months
│       │   ├── 02_reviews.py            # templated reviews per rating
│       │   ├── 03_run.py                # runs all generators
│       │   ├── 04_eventhub_orders.py    # live streaming producer → Event Hub
│       │   ├── data/                    # ready-to-use CSVs (customers, restaurants, menus, ...)
│       │   └── sql/                     # Azure SQL DDL, CDC/change-tracking utility script
│       ├── 01_pipelines/
│       │   ├── pipeline_ingest_eventhub.py
│       │   └── pipeline_bronze_to_gold/
│       │       ├── silver/              # fact_orders.py, fact_order_items.py, fact_reviews.sql
│       │       └── gold/                # d_sales_summary.py, d_customer_360.py, d_restaurant_reviews.py
│       ├── diagrams/                    # architecture + data-model diagrams
│       ├── commands_used.md             # ad-hoc SQL / CLI commands used in the project
│       └── dashboard_metrics.md         # dashboard metric catalog
├── delta_lake/                          # bonus: Delta Lake deep-dive notebooks (see below)
├── Output/                              # screenshots of the running pipelines & dashboards
├── requirements.txt
└── .gitignore
```

### Bonus — Delta Lake deep-dive notebooks
The [`delta_lake/`](delta_lake/) folder contains standalone learning notebooks: DML on Delta tables,
time travel & versioning, schema validation & evolution, Parquet→Delta, deletion vectors, shallow &
deep clones, `OPTIMIZE`/`VACUUM`, `ZORDER`, and Liquid Clustering — with supporting diagrams under
`delta_lake/docs/images/`.

---

## Getting started

### Prerequisites
- An **Azure** subscription (Event Hub, Azure SQL Database) and a **Databricks** workspace
  (premium, with Unity Catalog).
- **Databricks CLI** (to attach a minimal-compute cluster policy to the Lakeflow ingestion gateway).
- **Python 3.10+**, and a SQL client such as **DataGrip** (or any client) to load the seed CSVs.

### 1. Generate / load synthetic data
Either use the ready-made CSVs in
[`projects/databricks-e2e-project/00_synthetic_data/data/`](projects/databricks-e2e-project/00_synthetic_data/data/),
or regenerate them:

```bash
cd projects/databricks-e2e-project/00_synthetic_data
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python 03_run.py
```

### 2. Configure secrets
Copy the sample environment file and fill in your own values (never commit real secrets):

```bash
cp .env.example .env
```

`.env` holds the Event Hub connection string and Event Hub name used by the streaming producer.

### 3. Stand up the sources
- Create an **Event Hub namespace** (Standard tier, Kafka surface enabled) and an `orders` Event Hub
  with **send** (producer) and **listen** (Databricks read) policies.
- Create an **Azure SQL Database**, run the DDL in
  [`00_synthetic_data/sql/azuresqldatabase_setup.sql`](projects/databricks-e2e-project/00_synthetic_data/sql/azuresqldatabase_setup.sql),
  import the CSVs, then enable change tracking + CDC using
  [`00_synthetic_data/sql/utility_script.sql`](projects/databricks-e2e-project/00_synthetic_data/sql/utility_script.sql).

### 4. Stream live orders
```bash
python 04_eventhub_orders.py   # emits one order every ~3 seconds
```

### 5. Build the platform in Databricks
Create the `00_landing` / `01_bronze` / `02_silver` / `03_gold` schemas, then set up the Lakeflow
Connect and Spark Declarative pipelines from
[`01_pipelines/`](projects/databricks-e2e-project/01_pipelines/), orchestrate them with a Workflow,
and build the two AI/BI dashboards. See
[`commands_used.md`](projects/databricks-e2e-project/commands_used.md) for the exact CLI/SQL commands.

---

## Cost control

This project is intentionally cheap to run if you're careful:
- Attach a **minimal-compute cluster policy** (1 fixed worker) to the Lakeflow ingestion **gateway**
  (which runs on classic compute) — see `commands_used.md`.
- Use **serverless** for ingestion pipelines and a small (2X-Small) SQL warehouse with a short
  auto-stop.
- **Turn off all pipelines and gateways** when you're done — the gateway is continuous and will keep
  running otherwise.
- Prefer a serverless / general-purpose SQL DB tier and delete resources when finished.

---

## Concept vault

Concepts covered in depth along the way: **Unity Catalog** (metastore → catalog → schema →
table/view/volume/function, governance, lineage, audit) and **Spark Declarative Pipelines**
(declarative what-not-how, automatic dependency graphs, streaming tables vs. materialized views,
append vs. auto-CDC flows, SCD Type 1/2, data-quality expectations, and the cost-model-driven
incremental vs. full-recompute decision).

---

## Acknowledgements

Big thanks to **[Afaque Ahmad](https://github.com/afaqueahmad7117)** — this project is built by
following his excellent end-to-end Databricks walkthrough:

- 📺 YouTube: <https://www.youtube.com/watch?v=vy4G86q1rQY>
- 💻 Original repository: <https://github.com/afaqueahmad7117/databricks-masterclass>

Please check out his channel and repo, and give them a star ⭐ — the architecture, concepts, and
teaching here are all thanks to his work.

---

## License

See [`LICENSE`](LICENSE) if present. The synthetic data is generated and does not represent any real
business or individuals.
