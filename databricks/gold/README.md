# Gold layer

This folder contains a Databricks notebook that builds reporting-ready Delta tables for the ecommerce medallion architecture.

## What it creates

- `ecommerce.gold.fact_order_items`: order-line level fact table for BI analysis
- `ecommerce.gold.fact_daily_sales`: daily sales aggregates by product and geography

## Run order

1. Run the bronze ingestion notebook
2. Run the silver SCD2 notebook
3. Run this gold notebook
