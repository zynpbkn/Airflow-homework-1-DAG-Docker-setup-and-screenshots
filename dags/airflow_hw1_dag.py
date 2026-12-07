import re
from datetime import datetime

import pandas as pd
from sqlalchemy import text
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = "postgresql_conn"
BASE_URL = "https://raw.githubusercontent.com/erkansirin78/datasets/master/retail_db"


def to_snake(name: str) -> str:
    # orderItemSubTotal -> order_item_sub_total
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


def load_csv_to_staging(file_name: str, table_name: str):
    df = pd.read_csv(f"{BASE_URL}/{file_name}")
    df.columns = [to_snake(c) for c in df.columns]

    engine = PostgresHook(postgres_conn_id=CONN_ID).get_sqlalchemy_engine()

    # Tablo yoksa sadece yapıyı oluşturur (view bağımlılığı olduğu için DROP etmiyoruz)
    df.head(0).to_sql(table_name, engine, schema="staging", if_exists="append", index=False)

    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE staging.{table_name}"))

    df.to_sql(
        table_name,
        engine,
        schema="staging",
        if_exists="append",
        index=False,
        chunksize=10000,
        method="multi",
    )


with DAG(
    dag_id="airflow_hw1_dag",
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["homework"],
) as dag:

    t1 = SQLExecuteQueryOperator(
        task_id="create_staging_schema",
        conn_id=CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS staging;",
    )

    t2 = PythonOperator(
        task_id="load_orders",
        python_callable=load_csv_to_staging,
        op_kwargs={"file_name": "orders.csv", "table_name": "orders"},
    )

    t3 = PythonOperator(
        task_id="load_order_items",
        python_callable=load_csv_to_staging,
        op_kwargs={"file_name": "order_items.csv", "table_name": "order_items"},
    )

    t4 = PythonOperator(
        task_id="load_products",
        python_callable=load_csv_to_staging,
        op_kwargs={"file_name": "products.csv", "table_name": "products"},
    )

    t5 = SQLExecuteQueryOperator(
        task_id="create_serving_schema",
        conn_id=CONN_ID,
        sql="CREATE SCHEMA IF NOT EXISTS serving;",
    )

    t6 = SQLExecuteQueryOperator(
        task_id="create_view_product_status_track",
        conn_id=CONN_ID,
        sql="""
        CREATE OR REPLACE VIEW serving.v_product_status_track AS
        SELECT
            o.order_id,
            o.order_date,
            o.order_customer_id,
            o.order_status,
            oi.order_item_name        AS order_item_id,
            oi.order_item_quantity,
            oi.order_item_sub_total,
            oi.order_item_product_price,
            p.product_id,
            p.product_name,
            p.product_price
        FROM staging.orders o
        JOIN staging.order_items oi ON o.order_id = oi.order_item_order_id
        JOIN staging.products p     ON oi.order_item_product_id = p.product_id;
        """,
    )

    t1 >> t2 >> t3 >> t4 >> t5 >> t6