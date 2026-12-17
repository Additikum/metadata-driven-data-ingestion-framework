# Metadata-Driven Data Ingestion Framework

A Python-based metadata-driven data ingestion framework designed to automate data extraction, validation, and loading across multiple data sources.

## Overview

The Metadata-Driven Data Ingestion Framework is a reusable data engineering project that uses database-driven configurations to manage ingestion pipelines without hardcoding pipeline-specific logic.

It aims to simplify data integration by separating pipeline metadata from ingestion logic, making the framework scalable and easier to maintain.

## Key Features

- **Metadata-Driven Architecture:** Configure ingestion pipelines using database metadata.
- **Multiple Source Formats:** Support for CSV and JSON, with Excel, REST API, and database connectors planned.
- **Data Validation:** Validate required columns, data types, and missing values.
- **Full Load:** Load complete datasets into target tables.
- **Incremental Load:** Process changed and newly arriving records.
- **Upsert Operations:** Insert new records and update existing records using primary keys.
- **Watermark Management:** Track the latest processed values.
- **Late-Arriving Data Handling:** Detect and process records that arrive with older timestamps.
- **Audit Logging:** Maintain execution status and ingestion details.
- **Transaction Safety:** Use database transactions to protect data consistency.

## Architecture

```text
          Pipeline Metadata
                 |
                 v
          Metadata Reader
                 |
                 v
          Ingestion Engine
                 |
          +------+------+
          |             |
          v             v
     CSV Extractor  JSON Extractor
          |             |
          +------+------+
                 |
                 v
          Data Validation
                 |
                 v
           Data Loading
                 |
          +------+------+
          |             |
          v             v
       Full Load    Incremental Load
                        |
                        v
                 Upsert Operations
                        |
                        v
                 Watermark Update
                        |
                        v
                  Audit Logging
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Ingestion engine and processing logic |
| SQLite | Metadata and local development database |
| SQL | Data storage and querying |
| CSV | Structured file ingestion |
| JSON | Semi-structured file ingestion |
| OpenPyXL | Excel file support (planned integration) |
| FastAPI | API layer (planned) |
| PostgreSQL | Production database (planned) |

## Project Structure

```text
metadata-driven-data-ingestion-framework/
│
├── data/
│   ├── customers.csv
│   ├── transactions.csv
│   └── products.json
│
├── ingestion/
│   ├── __init__.py
│   ├── metadata_reader.py
│   ├── extractors.py
│   ├── validators.py
│   ├── loaders.py
│   └── engine.py
│
├── main
