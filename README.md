# Real-Time-End-to-End_Data_Pipeline-Using-Kafka-Airflow-DBT-Snowflake

## Real-Time Banking Data Pipeline Using CDC, Kafka, Airflow, dbt & Snowflake

An end-to-end banking data engineering implementation demonstrating how transactional database changes can be captured, streamed, processed, stored, and transformed into analytics-ready datasets using **PostgreSQL, Debezium, Apache Kafka, MinIO, Apache Airflow, dbt, and Snowflake**.

Synthetic banking records are generated in PostgreSQL. Debezium captures database changes through logical replication and publishes them to Kafka topics. A Python consumer extracts row data from CDC events and writes Parquet files to MinIO in batches. Airflow schedules ingestion into Snowflake, where dbt builds staging models, snapshots, dimensions, and facts.

The pipeline uses CDC and event streaming for upstream data movement, while downstream warehouse ingestion and transformations are scheduled. It is a learning implementation and does not claim a real-time latency guarantee.

## Project Overview

Banking platforms generate different types of data, including customer information, account details, and financial transactions. Moving this data into an analytical environment requires a structured approach to data ingestion, processing, storage, and transformation.

This project demonstrates a CDC-based architecture that brings these components together. It uses synthetic banking data to illustrate how data moves from a transactional PostgreSQL database through an event-streaming layer and object storage before reaching a cloud data warehouse.

The implementation focuses on:

- Capturing database changes using Debezium and PostgreSQL logical replication.
- Streaming change events through Apache Kafka.
- Extracting row data from CDC events and storing Parquet files in MinIO.
- Orchestrating ingestion and transformation workflows with Apache Airflow.
- Building analytical data models using dbt and Snowflake.
- Running configured dbt validation and deployment workflows through GitHub Actions.

## Architecture

```mermaid
flowchart TD
    A["Python Data Generator<br/>Faker"] --> B["PostgreSQL 15"]
    B --> C["Debezium CDC Connector"]
    C --> D["Apache Kafka"]
    D --> E["Python Kafka Consumer"]
    E --> F["MinIO<br/>Parquet Files"]
    F --> G["Apache Airflow"]
    G --> H["Snowflake<br/>Raw Layer"]
    H --> I["dbt Staging Models"]
    I --> J["Snapshots"]
    J --> K["Dimension Models"]
    I --> L["Fact Model"]
```

## Technology Stack

| Component | Technology | Purpose |
|---|---|---|
| Programming | Python | Data generation and event processing |
| Source Database | PostgreSQL 15 | Stores customer, account, and transaction data |
| CDC | Debezium | Captures database changes |
| Logical Replication | PostgreSQL `pgoutput` | Supplies changes to the Debezium connector |
| Event Streaming | Apache Kafka | Transports CDC events |
| Event Processing | Python Kafka consumer | Extracts row data and writes per-topic batches |
| Object Storage | MinIO | Stores processed data in Parquet format |
| Storage Compatibility | S3-compatible API | Provides object-storage operations through MinIO |
| Workflow Orchestration | Apache Airflow | Schedules and manages data workflows |
| Cloud Data Warehouse | Snowflake | Stores analytical data |
| Data Transformation | dbt | Builds staging, snapshot, dimension, and fact models |
| Containerization | Docker, Docker Compose | Runs the core infrastructure |
| CI/CD | GitHub Actions | Automates configured dbt workflows |
| Synthetic Data | Faker | Generates sample banking records |

## Data Pipeline Implementation

### 1. Source Data Generation

Python and the Faker library are used to generate synthetic banking data.

The project works with three primary entities:

- **Customers:** Customer identifiers and personal details.
- **Accounts:** Account identifiers and associated customer information.
- **Transactions:** Transaction identifiers, account references, amounts, and transaction details.

The generated records are inserted into PostgreSQL, which acts as the transactional source database.

### 2. Change Data Capture with Debezium

Debezium is configured with the PostgreSQL connector to capture database changes through PostgreSQL logical replication.

The connector uses the `pgoutput` logical decoding plugin to identify changes made to the source tables.

Captured change events are published to Apache Kafka topics, providing a structured way to move database changes into the downstream processing layer.

### 3. Event Processing with Apache Kafka and Python

Apache Kafka acts as the event-streaming layer between PostgreSQL and the downstream storage system.

A Python-based Kafka consumer reads events from the configured topics and prepares the extracted records for storage.

The consumer uses a fixed batch threshold of 50 records per topic and writes the extracted row data in Parquet format. It reads the `after` field from each event payload, so delete events are not written. Batches smaller than 50 records remain in memory and are not flushed on shutdown.

This approach separates source database activity from downstream file storage and provides a foundation for scalable event processing.

### 4. Object Storage with MinIO

MinIO provides S3-compatible object storage for the processed data.

The Python consumer writes Parquet files to MinIO, creating an intermediate storage layer between Kafka and the analytical warehouse.

Parquet provides a columnar storage format that is suitable for analytical processing and helps organize data for downstream ingestion. MinIO is the storage service implemented by this project. Amazon S3 is a possible alternative, but this repository does not configure or implement an S3 deployment.

### 5. Workflow Orchestration with Apache Airflow

Apache Airflow manages the scheduled data workflows.

The project includes DAGs for:

- Loading data files from MinIO into Snowflake.
- Scheduling ingestion every minute.
- Defining daily dbt snapshot and mart-model tasks.

For ingestion, the DAG downloads MinIO objects to the Airflow host/container's local directory, uploads them to Snowflake table stages with `PUT`, and loads them with `COPY INTO`. This is not a direct Snowflake-to-MinIO external-stage integration. The `COPY INTO` statement uses `ON_ERROR='CONTINUE'`, so individual load errors may be skipped. The Snowflake target tables and their compatible schemas must be prepared separately.

Airflow provides a centralized way to schedule the pipeline's data processing tasks. The daily dbt DAG currently declares snapshot and mart-run tasks without an explicit dependency between them, so their execution order is not guaranteed by the DAG.

### 6. Data Transformation with dbt and Snowflake

Snowflake serves as the analytical data warehouse, while dbt manages the transformation layer.

The dbt project follows a structured modelling approach.

**Staging Models**

The staging layer includes:

- `stg_customers`
- `stg_accounts`
- `stg_transactions`

These models select and cast source fields for downstream analysis. The customer and account staging models rank records by identifier and retain the row with the latest source `created_at`; the transaction staging model selects and casts transaction fields.

**Snapshots**

The project uses dbt snapshots with a check-based strategy to track changes in customer and account records over time. The snapshots compare configured customer and account columns and store snapshot history in the `ANALYTICS` schema.

This supports historical tracking and provides a foundation for Slowly Changing Dimension (SCD) Type 2 modelling.

**Dimension Models**

The project builds:

- `dim_customers`
- `dim_accounts`

These models provide structured customer and account information for analytical queries.

**Fact Model**

The `fact_transactions` model is designed to represent transaction-level business data.

It joins transaction records to account data to associate each transaction with its corresponding customer, supporting downstream analytical use cases.

The staging SQL reads a `v` column from each Snowflake raw source table. The repository does not include Snowflake DDL, so create the raw tables and configure the Parquet-to-table load mapping to provide the structure expected by those models.

## Data Modelling Approach

The project follows a layered transformation approach:

| Layer | Description |
|---|---|
| Source | Banking records generated and stored in PostgreSQL |
| CDC and Streaming | Database changes captured by Debezium and transported through Kafka |
| Object Storage | Processed records stored as Parquet files in MinIO |
| Raw | Source data loaded into Snowflake |
| Staging | Data extraction, standardization, and deduplication using dbt |
| Snapshot | Historical tracking of customer and account changes |
| Dimension | Customer and account analytical models |
| Fact | Transaction-level analytical model |

## CI/CD with GitHub Actions

GitHub Actions is included to automate configured dbt workflows.

The repository contains workflow definitions for:

- dbt project validation and compilation.
- Pull request-based workflow execution.
- Running dbt commands against Snowflake after pushes to `main`.
- Managing connection credentials through GitHub Secrets.

The CI workflow runs Ruff, attempts pytest, and compiles the dbt project for pull requests targeting `main` and pushes to `main` or `dev`. The pytest step is currently non-blocking (`pytest tests/ || echo "No tests yet"`). The CD workflow runs `dbt run` and `dbt test` against Snowflake on pushes to `main`. These workflows require the configured GitHub Secrets; the repository does not include a local `.dbt` profile.

## Repository Structure

```text
Real-Time-End-to-End_Data_Pipeline-Using-Kafka-Airflow-DBT-Snowflake/
│
├── .github/
│   └── workflows/
│       ├── ci.yml
│       └── cd.yml
│
├── banking_dbt/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   ├── snapshots/
│   └── .dbt/                 # Local profile directory; ignored by Git
│
├── consumer/
│   └── kafka_to_minio.py
│
├── data-generator/
│   └── faker_generator.py
│
├── docker/
│   └── dags/
│
├── kafka-debezium/
│   └── generate_and_post_connector.py
│
├── postgres/
│   └── schema.sql
│
├── docker-compose.yml
├── dockerfile-airflow.dockerfile
├── requirements.txt
├── .gitignore
├── .gitattributes
└── LICENSE
```

## Getting Started

### Prerequisites

Make sure the following tools are installed:

- Git
- Docker Desktop or Docker Engine
- Docker Compose
- Python 3.x
- A Snowflake account with the required database, schema, warehouse, and credentials

### 1. Clone the Repository

```bash
git clone https://github.com/Subhajit-Chowdhury/Real-Time-End-to-End_Data_Pipeline-Using-Kafka-Airflow-DBT-Snowflake.git

cd Real-Time-End-to-End_Data_Pipeline-Using-Kafka-Airflow-DBT-Snowflake
```

### 2. Configure Environment Variables

Create a local `.env` file (it is ignored by Git) before starting Docker Compose or the Python scripts. It must define the Compose settings for PostgreSQL, MinIO, and Airflow, plus the application settings used by the generator, connector, consumer, and Airflow DAGs.

The application reads `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `KAFKA_BOOTSTRAP`, `KAFKA_GROUP`, `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_BUCKET`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DB`, and `SNOWFLAKE_SCHEMA`. Docker Compose also requires `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD`, and `AIRFLOW_DB_NAME`.

The Compose file does not currently pass the MinIO and Snowflake application variables into the Airflow webserver and scheduler containers. Make those variables available to both Airflow services before running the DAGs. For the dbt profile, create `banking_dbt/.dbt/profiles.yml` locally; that directory is excluded from version control.

### 3. Start the Infrastructure

```bash
docker compose up -d --build
```

This starts the core services configured in Docker Compose, including PostgreSQL, Kafka, Kafka Connect, MinIO, and Airflow.

### 4. Set Up the Python Environment

```bash
python -m venv .venv
```

Activate the environment:

**Windows**
```bash
.venv\Scripts\activate
```

**Linux / macOS**
```bash
source .venv/bin/activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

### 5. Initialize the PostgreSQL Schema

```bash
docker compose cp ./postgres/schema.sql postgres:/tmp/schema.sql

docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /tmp/schema.sql'
```

### 6. Configure the Debezium Connector

After Kafka Connect is available, register the PostgreSQL connector:

```bash
python kafka-debezium/generate_and_post_connector.py
```

### 7. Generate Banking Data

Run the data generator:

```bash
python data-generator/faker_generator.py --once
```

### 8. Start the Kafka Consumer

```bash
python consumer/kafka_to_minio.py
```

The consumer reads the configured Kafka topics and prepares Parquet batches for MinIO storage.

### 9. Configure Snowflake and dbt

Create the dbt profile at:

```text
banking_dbt/.dbt/profiles.yml
```

Set the Snowflake connection details and credentials for your environment. The dbt sources are configured for `BANKING.RAW`, and the snapshots target `ANALYTICS`; align the profile, database objects, and Airflow environment variables with your Snowflake setup.

Create the Snowflake raw tables, warehouse, and any required staging objects before running the warehouse workflows. The raw source tables must expose the `v` column referenced by the dbt staging models.

## Key Learning Outcomes

This project brings together several important data engineering concepts:

- Building CDC-based data ingestion pipelines.
- Working with PostgreSQL logical replication and Debezium.
- Understanding Kafka topics and event-driven processing.
- Processing CDC row data with Python.
- Working with Parquet and S3-compatible object storage.
- Orchestrating data workflows using Apache Airflow.
- Loading data into Snowflake using `COPY INTO`.
- Implementing dbt staging, snapshots, dimensions, and fact models.
- Tracking selected customer and account changes with dbt snapshots (SCD Type 2-style history).
- Automating dbt workflows with GitHub Actions.
- Managing data infrastructure using Docker Compose.

## Acknowledgements

This project is my own implementation inspired by the banking modern data stack walkthrough created by **Jaya Chandra Kadiveti (Data with Jay)**.

Original project: [Banking Modern Data Stack](https://github.com/Jay61616/banking-modern-datastack)

Tutorial: [End-to-End Banking Data Engineering Project](https://youtu.be/uHiyZitmIS0?si=hqAe6HblkAVxzHHv)

Credit to the original creator for the learning reference and project inspiration.

## Author

**Subhajit Chowdhury**

Data Engineer | AWS Certified | Snowflake

- GitHub: [Subhajit-Chowdhury](https://github.com/Subhajit-Chowdhury)
- LinkedIn: [Connect with me](https://www.linkedin.com/in/subhajit-dataengineer/)

---

If you find this project useful, feel free to explore the repository and share your feedback.

**Thanks for visiting!**
