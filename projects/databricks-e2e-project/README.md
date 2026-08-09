# Databricks E2E Project — Restaurant Analytics

End-to-end restaurant-chain analytics platform on Databricks: streaming + batch ingestion,
a medallion lakehouse on Unity Catalog, an AI-enriched star schema, orchestration, and
two AI/BI dashboards.

> Full architecture, setup, and cost notes are in the [repository README](../../README.md).

![Project Architecture](diagrams/project_architecture.png)

## Data model (silver star schema)

![Data Model](diagrams/synthetic_data.png)

**Facts:** `fact_orders`, `fact_order_items`, `fact_reviews` (AI sentiment via Mosaic AI).
**Dimensions:** `dim_customers`, `dim_restaurants`, `dim_menu_items` (Lakeflow Connect CDC).

## Layout

| Path | What's inside |
| --- | --- |
| [`00_synthetic_data/`](00_synthetic_data/) | Data generators, ready-to-use seed CSVs, Azure SQL DDL + CDC utility scripts. |
| [`01_pipelines/`](01_pipelines/) | Event Hub streaming pipeline + Spark Declarative Pipelines for silver & gold. |
| [`diagrams/`](diagrams/) | Architecture and data-model diagrams. |
| [`commands_used.md`](commands_used.md) | Ad-hoc SQL / Databricks CLI commands used in the project. |
| [`dashboard_metrics.md`](dashboard_metrics.md) | Catalog of every dashboard metric. |

## Pipelines

- `01_pipelines/pipeline_ingest_eventhub.py` — streams orders from Event Hub into `01_bronze.orders`.
- `01_pipelines/pipeline_bronze_to_gold/silver/` — `fact_orders.py`, `fact_order_items.py`, `fact_reviews.sql`.
- `01_pipelines/pipeline_bronze_to_gold/gold/` — `d_sales_summary.py`, `d_restaurant_reviews.py`, `d_customer_360.py`.

Refer to [`commands_used.md`](commands_used.md) for the exact SQL and CLI commands (minimal-compute
cluster policy, CDC demo, SDP event-log query).
