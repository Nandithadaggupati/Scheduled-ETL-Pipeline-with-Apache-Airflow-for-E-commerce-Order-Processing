# Scheduled ETL Pipeline with Apache Airflow for E-Commerce Order Processing

This project implements a fully containerized, automated, and scheduled ETL pipeline using Apache Airflow and MySQL. The pipeline is designed to ingest daily transactional order data files (CSVs), validate/cleanse the data, quarantine invalid records with explicit reasons, and incrementally load valid records into an analytics data warehouse.

## Project Structure

```text
scheduled-etl-pipeline/
├── dags/
│   └── ecommerce_etl.py                    # Main Airflow DAG definition
├── etl_scripts/
│   ├── __init__.py
│   ├── data_generator.py                   # Script to generate synthetic order CSVs
│   ├── transform_logic.py                  # Python functions for data transformation
│   └── data_validation.py                  # Python functions for data quality checks
├── data/
│   └── raw_orders/                         # Directory for raw input data files
├── docker-compose.yml                      # Docker Compose configuration (MySQL & Airflow)
├── Dockerfile.etl                          # Dockerfile for Python ETL dependencies
├── requirements.txt                        # Python dependencies
├── .env.example                            # Example environment variables file
├── .gitignore                              # Git exclusion rules
├── README.md                               # Project documentation
└── tests/
    ├── test_transform_logic.py             # Unit tests for transformation
    └── test_data_validation.py             # Unit tests for validations
```

## System Architecture

The pipeline consists of three core containerized services configured via `docker-compose.yml`:
1. **`mysql_db`**: MySQL 8.0 instance acting as both the Airflow metadata database (`airflow_db`) and the destination data warehouse (`ecommerce_data`).
2. **`airflow-webserver`**: The Airflow user interface (accessible on `localhost:8080`).
3. **`airflow-scheduler`**: The worker that coordinates, schedules, and runs the DAG tasks.

```text
  [Raw CSV Files]
         │
         ▼ (Task 1: ingest_raw_data - Idempotent stage)
   [raw_orders (Staging)]
         │
         ├───────────────────────────────────┐
         ▼ (Task 2: transform_and_validate)   ▼ (Validation failures)
   [Valid Records (Temp CSV)]            [error_records (Quarantine JSON)]
         │
         ▼ (Task 3: load_fact_data_incrementally)
   [fact_orders (Warehouse)]
```

---

## Detailed Data Quality & Quarantine Strategy

A robust, enterprise-grade ETL pipeline must handle invalid data without throwing fatal task errors. This pipeline employs the **Quarantine Pattern** to isolate bad data while keeping the main execution pipeline active:

1. **Staging Pre-Validation & Key Conservation**:
   - Staged data must be loaded into the `raw_orders` staging table. However, since the staging table requires a unique `PRIMARY KEY` on `order_id`, files with null or duplicate `order_id`s could crash the database ingestion phase.
   - To prevent this, during `ingest_raw_data`:
     - Rows with missing/null `order_id` are loaded with a unique placeholder: `__MISSING_ID_STAGING__<index>__<uuid>`.
     - Rows with duplicate `order_id`s are loaded with a unique suffix: `<order_id>__DUP__<index>`.
     - This ensures all raw records are successfully staged without violating SQL database constraints.

2. **Validation Rules**:
   - **Rule 1 (Uniqueness & Nullity)**: Checks if `order_id` is missing/placeholder or is duplicated.
   - **Rule 2 (Positive Price)**: `item_price` must be a numeric value greater than zero.
   - **Rule 3 (Positive Quantity)**: `quantity` must be a positive integer greater than zero.
   - **Rule 4 (Valid Date)**: `order_date` must be a valid, parseable datetime.

3. **Data Splitting & Serialization**:
   - `validate_orders` splits the batch. Valid rows are passed to the next phase via temporary CSV paths.
   - Invalid rows are immediately inserted into the `error_records` quarantine table.
   - The entire raw record is stored as a JSON string in `source_data` (with any staging placeholders cleaned up and restored back to their original null/duplicate values), ensuring that data is preserved exactly as it arrived in the raw system for easy debugging.
   - An explicit error description listing all rule failures is recorded in the `error_message` column.

4. **Idempotency & Deduplication**:
   - All tasks use SQL `ON DUPLICATE KEY UPDATE` to prevent duplicating records on DAG runs.
   - The transformation task queries only unprocessed records by matching `raw_orders` against `fact_orders` and existing `error_records` (using MySQL `JSON_EXTRACT` to prevent reprocessing quarantined records).

---

## Setup & Running Instructions

### Prerequisites
* Docker and Docker Compose installed.
* Ensure ports `3306` (MySQL) and `8080` (Airflow UI) are free on your host.

### Step 1: Initialize Environment Configurations
Copy the template environment variables:
```bash
cp .env.example .env
```

### Step 2: Build and Start Containers
Spin up all services in the background:
```bash
docker-compose up -d
```
Docker Compose will automatically:
1. Spin up the MySQL database.
2. Initialize schemas in `sql/create_tables.sql` (creating `raw_orders`, `fact_orders`, `error_records`, and `ingested_files`).
3. Run the Airflow initialization service (`airflow-init`) to setup the metadata database.
4. Launch the Airflow Scheduler and Webserver.

### Step 3: Generate Mock transactional data
You can trigger the standalone generator script to populate mock daily CSV files containing both valid and invalid records:
```bash
# Executing inside the scheduler container
docker-compose exec airflow-scheduler python /opt/airflow/etl_scripts/data_generator.py
```
This will write 5 days of CSV files (from `20231001` to `20231005`) to `data/raw_orders/`.

### Step 4: Run the ETL Pipeline
1. Open the Airflow UI at `http://localhost:8080` in your browser. (The default credentials are not required by local executor, but if prompted, use `airflow`/`airflow`).
2. Locate the DAG `ecommerce_order_etl_pipeline`.
3. Unpause/Toggle the DAG to **Active**.
4. Click **Trigger DAG** to run the workflow.
5. You can view progress under Graph/Grid view and inspect the logs for each task. The logs will output standard metrics showing:
   - `Count of records ingested`
   - `Count of records successfully transformed`
   - `Count of records sent to quarantine`

---

## Running Automated Tests

We use `pytest` to run automated tests checking business transformations and validation logic.

### Option A: Run tests inside the Docker container (Recommended)
Run the tests directly inside the running scheduler container:
```bash
docker-compose exec airflow-scheduler pytest /opt/airflow/tests/ -v
```

### Option B: Run tests locally
Install dependencies and run tests:
```bash
pip install -r requirements.txt
pytest tests/ -v
```
