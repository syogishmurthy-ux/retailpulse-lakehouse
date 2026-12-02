-- Setup: a tiny warehouse that sleeps after 60 seconds, so the $400 trial lasts
USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS retailpulse_wh
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS retailpulse;
CREATE SCHEMA IF NOT EXISTS retailpulse.raw;
CREATE SCHEMA IF NOT EXISTS retailpulse.silver;
CREATE SCHEMA IF NOT EXISTS retailpulse.gold;

USE WAREHOUSE retailpulse_wh;
USE DATABASE retailpulse;

-- JSON-lines files, one object per line
CREATE OR REPLACE FILE FORMAT raw.json_lines TYPE = JSON STRIP_OUTER_ARRAY = FALSE;

-- Internal stage: Snowflake-managed storage where PUT uploads files (like the Databricks landing volume)
CREATE STAGE IF NOT EXISTS raw.landing FILE_FORMAT = raw.json_lines;

-- Raw tables keep the whole record as VARIANT (schema-on-read), plus audit columns
CREATE TABLE IF NOT EXISTS raw.sales_events (record VARIANT, source_file STRING, ingested_at TIMESTAMP_LTZ);
CREATE TABLE IF NOT EXISTS raw.product_changes (record VARIANT, source_file STRING, ingested_at TIMESTAMP_LTZ);
CREATE TABLE IF NOT EXISTS raw.shipment_updates (record VARIANT, source_file STRING, ingested_at TIMESTAMP_LTZ);
CREATE TABLE IF NOT EXISTS raw.stores (record VARIANT, source_file STRING, ingested_at TIMESTAMP_LTZ);
