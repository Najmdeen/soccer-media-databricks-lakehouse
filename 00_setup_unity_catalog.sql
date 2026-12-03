-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 — Unity Catalog Setup (Soccer Media Insights Lakehouse)
-- MAGIC
-- MAGIC Creates the dedicated Unity Catalog (`soccer_media`), Medallion schemas
-- MAGIC (`bronze`, `silver`, `gold`), and managed Unity Catalog Volume
-- MAGIC (`soccer_media.bronze.raw_football_data`) for landing raw JSON snapshots
-- MAGIC from the `football-data.org` API v4.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS soccer_media
COMMENT 'Soccer Media Insights — Europe Top 5 Football Leagues Medallion Lakehouse';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS soccer_media.bronze
COMMENT 'Raw JSON Volume landing zone and Bronze Delta ingestion tables';

CREATE SCHEMA IF NOT EXISTS soccer_media.silver
COMMENT 'Cleaned, flattened, deduplicated Silver Delta tables with Liquid Clustering';

CREATE SCHEMA IF NOT EXISTS soccer_media.gold
COMMENT 'Analytics-ready Gold tables: rolling 5-match team form, league KPIs, and European power rankings';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS soccer_media.bronze.raw_football_data
COMMENT 'Raw JSON payloads from football-data.org API v4 partitioned by entity and run_date';

-- COMMAND ----------

-- Verify catalog, schemas, and Volume
SHOW SCHEMAS IN soccer_media;

-- COMMAND ----------

SHOW VOLUMES IN soccer_media.bronze;
