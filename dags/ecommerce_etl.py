import sys
import os
from datetime import datetime, timedelta, timezone
import logging
import glob
import pandas as pd
import uuid
import json

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook

# Add the project root to python path to allow importing from etl_scripts
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from etl_scripts.transform_logic import calculate_total_order_value
from etl_scripts.data_validation import validate_orders

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 10, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'ecommerce_order_etl_pipeline',
    default_args=default_args,
    description='A scheduled ETL pipeline to process e-commerce orders into MySQL data warehouse',
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
)

def ingest_raw_data(**kwargs):
    """
    Scans the raw data directory for new CSV files, pre-processes missing and duplicate
    order_ids to satisfy staging database primary key constraints, and loads them
    idempotently into the raw_orders staging table.
    """
    hook = MySqlHook(mysql_conn_id='mysql_ecommerce_data')
    
    # Fetch already ingested files to maintain ingestion idempotency
    try:
        ingested_files_records = hook.get_records("SELECT filename FROM ingested_files")
        ingested_files = [r[0] for r in ingested_files_records]
    except Exception as e:
        logging.warning(f"Could not fetch ingested files, attempting to create table. Error: {e}")
        # Table might not exist yet, but should be initialized by entrypoint
        ingested_files = []

    raw_dir = "/opt/airflow/data/raw_orders"
    os.makedirs(raw_dir, exist_ok=True)
    
    csv_files = glob.glob(os.path.join(raw_dir, "*.csv"))
    new_files = [f for f in csv_files if os.path.basename(f) not in ingested_files]
    
    if not new_files:
        logging.info("No new files found to ingest. Count of records ingested: 0")
        return
    
    logging.info(f"Found {len(new_files)} new files to ingest: {[os.path.basename(f) for f in new_files]}")
    total_records_ingested = 0
    
    for file_path in sorted(new_files):
        filename = os.path.basename(file_path)
        logging.info(f"Processing file: {filename}")
        
        try:
            df = pd.read_csv(file_path)
        except Exception as e:
            logging.error(f"Failed to read CSV file {filename}: {e}")
            continue
            
        # Identify duplicate order_ids within the file batch to handle primary key conflicts in staging
        non_null_ids = df['order_id'].dropna().astype(str).str.strip()
        dup_ids = set(non_null_ids[non_null_ids.duplicated()])
        
        dup_counts = {}
        rows_to_insert = []
        
        for idx, row in df.iterrows():
            oid = row.get('order_id')
            cust_id = row.get('customer_id')
            prod_name = row.get('product_name')
            price = row.get('item_price')
            qty = row.get('quantity')
            odate = row.get('order_date')
            
            # Staging load timestamp
            load_ts = datetime.now(timezone.utc).replace(tzinfo=None).strftime('%Y-%m-%d %H:%M:%S')
            
            # 1. Handle missing order_id by generating a unique placeholder
            if pd.isnull(oid) or str(oid).strip() == '':
                staged_oid = f"__MISSING_ID_STAGING__{idx}__{uuid.uuid4().hex[:8]}"
            else:
                oid_str = str(oid).strip()
                # 2. Handle duplicate order_id by appending a suffix
                if oid_str in dup_ids:
                    count = dup_counts.get(oid_str, 0)
                    staged_oid = f"{oid_str}__DUP__{count}"
                    dup_counts[oid_str] = count + 1
                else:
                    staged_oid = oid_str
                    
            # Safe parsing for decimals
            staged_price = None
            if not pd.isnull(price):
                try:
                    staged_price = float(price)
                except ValueError:
                    pass
                    
            # Safe parsing for integers
            staged_qty = None
            if not pd.isnull(qty):
                try:
                    staged_qty = float(qty)
                    if staged_qty.is_integer():
                        staged_qty = int(staged_qty)
                except ValueError:
                    pass
                    
            # Safe parsing for datetime
            staged_odate = None
            if not pd.isnull(odate):
                try:
                    parsed_date = pd.to_datetime(odate)
                    if not pd.isnull(parsed_date):
                        staged_odate = parsed_date.strftime('%Y-%m-%d %H:%M:%S')
                except Exception:
                    pass
                    
            rows_to_insert.append((
                staged_oid,
                str(cust_id).strip() if not pd.isnull(cust_id) else None,
                str(prod_name) if not pd.isnull(prod_name) else None,
                staged_price,
                staged_qty,
                staged_odate,
                load_ts
            ))
            
        # Bulk upsert into raw_orders
        if rows_to_insert:
            upsert_query = """
            INSERT INTO raw_orders (
                order_id, customer_id, product_name, item_price, quantity, order_date, load_timestamp
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                customer_id = VALUES(customer_id),
                product_name = VALUES(product_name),
                item_price = VALUES(item_price),
                quantity = VALUES(quantity),
                order_date = VALUES(order_date),
                load_timestamp = VALUES(load_timestamp)
            """
            conn = hook.get_conn()
            cursor = conn.cursor()
            cursor.executemany(upsert_query, rows_to_insert)
            conn.commit()
            cursor.close()
            conn.close()
            
            total_records_ingested += len(rows_to_insert)
            logging.info(f"Successfully staged {len(rows_to_insert)} records from {filename} into raw_orders.")
            
        # Record file as ingested
        hook.run("INSERT INTO ingested_files (filename, ingested_at) VALUES (%s, %s) ON DUPLICATE KEY UPDATE ingested_at=VALUES(ingested_at)", 
                 parameters=(filename, datetime.now(timezone.utc).replace(tzinfo=None).strftime('%Y-%m-%d %H:%M:%S')))
                 
    logging.info(f"Ingestion process finished. Count of records ingested: {total_records_ingested}")


def transform_and_validate_data(**kwargs):
    """
    Reads unprocessed records from the staging table, performs validations, splits the
    records into valid/invalid, quarantines invalid ones, calculates total order value,
    and writes valid records to a temporary file.
    """
    hook = MySqlHook(mysql_conn_id='mysql_ecommerce_data')
    
    # Query only records that are not in fact_orders and not already in error_records
    query = """
    SELECT order_id, customer_id, product_name, item_price, quantity, order_date, load_timestamp
    FROM raw_orders
    WHERE order_id NOT IN (
        SELECT order_id FROM fact_orders WHERE order_id IS NOT NULL
    )
    AND order_id NOT IN (
        SELECT JSON_UNQUOTE(JSON_EXTRACT(source_data, '$.staged_order_id'))
        FROM error_records
        WHERE source_data IS NOT NULL 
          AND JSON_UNQUOTE(JSON_EXTRACT(source_data, '$.staged_order_id')) IS NOT NULL
    )
    """
    
    df = hook.get_pandas_df(query)
    
    if df.empty:
        logging.info("No new records to transform and validate.")
        logging.info("Count of records successfully transformed: 0")
        logging.info("Count of records sent to quarantine: 0")
        return None
        
    logging.info(f"Retrieved {len(df)} records from staging table for transformation and validation.")
    
    # Enforce data quality validation
    valid_df, invalid_df = validate_orders(df)
    
    # Process invalid records (Quarantine)
    count_quarantined = len(invalid_df)
    if count_quarantined > 0:
        logging.info(f"Quarantining {count_quarantined} invalid records.")
        insert_error_query = """
        INSERT INTO error_records (source_data, error_message, detected_at)
        VALUES (%s, %s, %s)
        """
        errors_to_insert = []
        for _, row in invalid_df.iterrows():
            # Format datetime safely for MySQL insertion
            det_at = row['detected_at']
            if isinstance(det_at, pd.Timestamp):
                det_at_str = det_at.strftime('%Y-%m-%d %H:%M:%S')
            else:
                det_at_str = datetime.now(timezone.utc).replace(tzinfo=None).strftime('%Y-%m-%d %H:%M:%S')
                
            errors_to_insert.append((
                row['source_data'],
                row['error_message'],
                det_at_str
            ))
            
        conn = hook.get_conn()
        cursor = conn.cursor()
        cursor.executemany(insert_error_query, errors_to_insert)
        conn.commit()
        cursor.close()
        conn.close()
        logging.info(f"Successfully loaded {count_quarantined} records into error_records (quarantine).")
    
    # Process valid records (Transformation)
    count_transformed = 0
    temp_file_path = None
    if not valid_df.empty:
        count_transformed = len(valid_df)
        logging.info(f"Transforming {count_transformed} valid records.")
        
        # Calculate total_order_value
        transformed_df = calculate_total_order_value(valid_df)
        
        # Write to temporary file to avoid XCom size limit crashes
        processed_dir = "/opt/airflow/data/processed"
        os.makedirs(processed_dir, exist_ok=True)
        
        run_id = kwargs.get('run_id', uuid.uuid4().hex)
        # Sanitize run_id for filepath
        safe_run_id = "".join([c if c.isalnum() else "_" for c in run_id])
        temp_file_path = os.path.join(processed_dir, f"valid_orders_{safe_run_id}.csv")
        
        transformed_df.to_csv(temp_file_path, index=False)
        logging.info(f"Saved {count_transformed} transformed records to temp path: {temp_file_path}")
        
    logging.info(f"Transformation complete. Count of records successfully transformed: {count_transformed}")
    logging.info(f"Count of records sent to quarantine: {count_quarantined}")
    
    return temp_file_path


def load_fact_data_incrementally(**kwargs):
    """
    Reads the temporary file containing validated and transformed data, and
    performs an incremental load into the fact_orders table.
    """
    ti = kwargs['ti']
    # Pull the temp file path from the transform task
    temp_file_path = ti.xcom_pull(task_ids='transform_and_validate_data')
    
    if not temp_file_path or not os.path.exists(temp_file_path):
        logging.info("No transformed data path received from previous task. Incremental load skipped.")
        return
        
    logging.info(f"Reading valid records from temporary file: {temp_file_path}")
    
    try:
        df = pd.read_csv(temp_file_path)
    except Exception as e:
        logging.error(f"Failed to read temporary file {temp_file_path}: {e}")
        return
        
    if df.empty:
        logging.info("Temporary file is empty. Incremental load skipped.")
        # Cleanup
        try:
            os.remove(temp_file_path)
        except Exception:
            pass
        return
        
    hook = MySqlHook(mysql_conn_id='mysql_ecommerce_data')
    rows_to_insert = []
    
    for _, row in df.iterrows():
        # Audit trail processed timestamp
        processed_ts = datetime.now(timezone.utc).replace(tzinfo=None).strftime('%Y-%m-%d %H:%M:%S')
        
        # Ensure order_date is formatted properly
        odate = row.get('order_date')
        if not pd.isnull(odate):
            odate_str = pd.to_datetime(odate).strftime('%Y-%m-%d %H:%M:%S')
        else:
            odate_str = None
            
        rows_to_insert.append((
            str(row.get('order_id')).strip(),
            str(row.get('customer_id')).strip() if not pd.isnull(row.get('customer_id')) else None,
            str(row.get('product_name')) if not pd.isnull(row.get('product_name')) else None,
            float(row.get('total_order_value')),
            odate_str,
            processed_ts
        ))
        
    # Idempotent load using INSERT ... ON DUPLICATE KEY UPDATE
    upsert_query = """
    INSERT INTO fact_orders (
        order_id, customer_id, product_name, total_order_value, order_date, processed_timestamp
    ) VALUES (%s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        customer_id = VALUES(customer_id),
        product_name = VALUES(product_name),
        total_order_value = VALUES(total_order_value),
        order_date = VALUES(order_date),
        processed_timestamp = VALUES(processed_timestamp)
    """
    
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.executemany(upsert_query, rows_to_insert)
    conn.commit()
    cursor.close()
    conn.close()
    
    logging.info(f"Successfully loaded {len(rows_to_insert)} records into fact_orders.")
    
    # Clean up the temporary file to prevent container storage bloat
    try:
        os.remove(temp_file_path)
        logging.info(f"Removed temporary file: {temp_file_path}")
    except Exception as e:
        logging.warning(f"Could not remove temporary file {temp_file_path}: {e}")


# Define DAG Tasks
ingest_task = PythonOperator(
    task_id='ingest_raw_data',
    python_callable=ingest_raw_data,
    provide_context=True,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform_and_validate_data',
    python_callable=transform_and_validate_data,
    provide_context=True,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_fact_data_incrementally',
    python_callable=load_fact_data_incrementally,
    provide_context=True,
    dag=dag,
)

# Set Task Dependencies
ingest_task >> transform_task >> load_task
