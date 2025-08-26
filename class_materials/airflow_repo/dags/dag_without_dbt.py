from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator, SQLColumnCheckOperator, SQLCheckOperator
from airflow.operators.python import BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

def _check_table_c_exist(**context):
    from duckdb import connect
    conn = connect('/tmp/example.duckdb')
    cursor = conn.cursor()
    result = cursor.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='table_c'").fetchone()[0]
    cursor.close()
    conn.close()
    return 'insert_into_table_c' if result > 0 else 'create_table_c'

with DAG(
    'dag_without_dbt',
    start_date=days_ago(1),
    schedule_interval='@daily',
    catchup=False,
) as dag:

    sensor_table_a = SqlSensor(
        task_id='sensor_table_a',
        conn_id='duckdb_conn',
        sql="""
        SELECT count(*) FROM table_a WHERE DATE(inserted_at) = CURRENT_DATE
        """,
        mode='reschedule',
        poke_interval=60,
        timeout=300,
    )

    sensor_table_b = SqlSensor(
        task_id='sensor_table_b',
        conn_id='duckdb_conn',
        sql="""
        SELECT count(*) FROM table_b WHERE DATE(inserted_at) = CURRENT_DATE
        """,
        mode='reschedule',
        poke_interval=60,
        timeout=300,
    )

    branch_check_table_c = BranchPythonOperator(
        task_id='branch_check_table_c',
        python_callable=_check_table_c_exist,
        provide_context=True,
    )

    create_table_c = SQLExecuteQueryOperator(
        task_id='create_table_c',
        conn_id='duckdb_conn',
        sql="""
        CREATE TABLE table_c (
            id INTEGER,
            name VARCHAR,
            amount DOUBLE,
            inserted_at DATE
        );
        INSERT INTO table_c (id, name, amount, inserted_at)
        SELECT a.id, a.name, b.amount, CURRENT_DATE
        FROM table_a a
        JOIN table_b b ON a.id = b.id
        WHERE DATE(a.inserted_at) = CURRENT_DATE AND DATE(b.inserted_at) = CURRENT_DATE;
        """
    )

    insert_into_table_c = SQLExecuteQueryOperator(
        task_id='insert_into_table_c',
        conn_id='duckdb_conn',
        sql="""
        INSERT INTO table_c (id, name, amount, inserted_at)
        SELECT a.id, a.name, b.amount, CURRENT_DATE
        FROM table_a a
        JOIN table_b b ON a.id = b.id
        WHERE DATE(a.inserted_at) = CURRENT_DATE AND DATE(b.inserted_at) = CURRENT_DATE;
        """,
    )

    final_check_table_c = SQLCheckOperator(
        task_id='final_check_table_c',
        conn_id='duckdb_conn',
        sql="""
        SELECT count(*) FROM table_c WHERE inserted_at = CURRENT_DATE
        """,
        trigger_rule=TriggerRule.NONE_FAILED,
    )

    [sensor_table_a, sensor_table_b] >> branch_check_table_c >> [create_table_c, insert_into_table_c] >> final_check_table_c
