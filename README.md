# E-Commerce OLTP Layer (Phase 1)

This is the operational database layer of the enterprise-style analytics
portfolio project:

```
PostgreSQL (OLTP)  →  Databricks (Bronze → Silver → Gold, Delta Lake)  →  Power BI + Excel
```

## What's in this phase

- `schema.sql` — normalized (3NF) OLTP schema: customers, products,
  categories, warehouses, inventory, orders, order_items. Includes
  `updated_at` triggers on mutable tables so downstream extraction can do
  `WHERE updated_at > last_extract_time` — the standard batch/CDC pattern.
- `generate_data.py` — synthetic data generator (Faker + psycopg2) with two
  modes:
  - `init` — one-time full seed: categories, warehouses, products,
    inventory, customers, and a historical batch of orders spread over
    12-24 months (scale-dependent), with realistic status distributions
    (most orders end up `delivered`, some `returned`/`cancelled`).
  - `incremental` — simulates "one more day of business": new pending
    orders, in-flight orders progressing to their next status
    (`pending → processing → shipped → delivered`), a handful of product
    price changes, and a handful of customer address changes. Run this
    repeatedly to give your extraction/CDC layer real changes to detect.

## Setup

1. Create a Postgres database (local, Docker, or any host you like):
   ```bash
   createdb ecommerce
   ```
2. Apply the schema:
   ```bash
   psql -d ecommerce -f schema.sql
   ```
3. Install Python dependencies:
   ```bash
   pip install -r requirements.txt --break-system-packages
   ```
4. Copy `.env.example` to `.env` and adjust credentials if needed.

## Usage

Full seed (pick a scale — `small`, `medium`, or `large`):
```bash
python generate_data.py --mode init --scale medium
```

Then, whenever you want to simulate "another day" of business activity
(useful for testing your batch extraction / incremental load logic):
```bash
python generate_data.py --mode incremental
```

### Scale presets

| Scale  | Customers | Products | Initial orders | History window |
|--------|-----------|----------|-----------------|-----------------|
| small  | 2,000     | 150      | 20,000          | 12 months       |
| medium | 20,000    | 400      | 150,000         | 18 months       |
| large  | 100,000   | 800      | 600,000         | 24 months       |

`medium` is a good default for the Databricks Community Edition cluster
limits (single node, ~15GB) you'll be using in the next phase.

## What this sets up for later phases

- The `updated_at` columns are your hook for incremental extraction into
  the bronze layer.
- The fact that prices and addresses change *after* initial creation is
  what makes Slowly Changing Dimension (SCD Type 2) logic in the silver
  layer meaningful — without changing data, there's nothing to historize.
- Order status progression over time gives you a realistic base for
  funnel/conversion and fulfillment-time analysis in the gold layer and
  Power BI.

## Next phase

Export/extract these tables into Databricks Community Edition and build
the bronze layer (raw landing) — see the follow-up conversation for that
step.

## New web application

A Spring Boot backend and Angular frontend are now available under the
[Application/backend](Application/backend) and [Application/frontend](Application/frontend) folders.

### Backend

```bash
cd Application/backend
$env:JAVA_HOME='C:\Program Files\Java\jdk-21.0.12'
$env:PATH="$env:JAVA_HOME\bin;$env:PATH"
.\maven\apache-maven-3.9.9\bin\mvn.cmd spring-boot:run
```

### Frontend

```bash
cd Application/frontend
npm install
npm start
```

The backend is configured to connect to PostgreSQL on port 5433 using the
same credentials as the compose-based database in this repository.
