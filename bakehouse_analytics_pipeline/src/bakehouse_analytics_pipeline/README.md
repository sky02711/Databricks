# Bakehouse Analytics — Sample Data Engineering Project

A production-style medallion data platform built on the `samples.bakehouse` retail dataset
(franchises, customers, suppliers, transactions, customer reviews) using a Lakeflow
Spark Declarative Pipeline (SDP).

## Architecture

```
samples.bakehouse (source)
        |
        v  streaming ingestion + audit metadata (_ingested_at, _source)
workspace.bakehouse_bronze   -- raw landing zone, schema-on-read
        |
        v  dedupe, standardize (snake_case), data-quality expectations
workspace.bakehouse_silver   -- cleansed, validated, business-ready
        |
        v  joins + aggregations
workspace.bakehouse_gold     -- reporting KPIs
```

## Datasets

| Layer | Dataset | Purpose |
| --- | --- |
| Bronze | bronze_transactions, bronze_customers, bronze_franchises, bronze_suppliers, bronze_reviews | Incremental raw ingestion with audit metadata |
| Silver | silver_transactions, silver_customers, silver_franchises, silver_suppliers, silver_reviews | Deduplicated, standardized, validated (hard/soft expectations) |
| Gold | gold_franchise_performance | Revenue, basket and engagement KPIs per franchise |
| Gold | gold_daily_sales | Daily revenue trend across all franchises |
| Gold | gold_product_sales | Product revenue by country with revenue rank |

## Data quality rules (silver)

* Transactions (hard, rows dropped): quantity > 0, unit_price > 0, total_price = quantity * unit_price
* Transactions (soft, tracked): payment_method in (amex, mastercard, visa)
* Dimension keys (hard): customer_id / franchise_id / supplier_id / review_id NOT NULL
* PCI note: card numbers are kept in bronze only and never promoted to silver

## Project layout

```
bakehouse_analytics/
  README.md
  transformations/
    bronze/   one file per bronze dataset
    silver/   one file per silver dataset
    gold/     one file per gold dataset
```

## How to run

Open the pipeline and click **Start** (or let the scheduled job run it). Each update:
ingests new source rows into bronze, refreshes silver views, and recomputes gold KPIs.

## Reporting & monitoring

* **Dashboard**: `Bakehouse Sales Overview.lvdash.json` — KPI counters (revenue, transactions,
  customers, franchises), daily revenue trend, revenue by country, top 10 franchises and top 10 products.
* **Post-verification alerts** (SQL alerts, evaluated daily on a morning schedule):
  * `Bakehouse – Gold data freshness` — fires when the newest gold row is older than 7 days.
  * `Bakehouse – Bronze vs Silver row parity` — fires when bronze and silver transaction counts diverge.
  * `Bakehouse – Revenue drop vs daily average` — fires when the latest day's revenue falls below half the daily average.
  * `Bakehouse – Pipeline update failures` — fires when the pipeline had a FAILED update in the last 7 days.
