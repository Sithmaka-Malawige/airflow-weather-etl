from datetime import datetime

from airflow.sdk import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook


@dag(
    dag_id="test_mysql_connection",
    start_date=datetime(2026, 12, 1),
    schedule=None,          # run only when we click "Trigger"
    catchup=False,
    tags=["test", "mysql"],
)
def test_mysql_connection():

    @task
    def check_mysql():
        hook = MySqlHook(mysql_conn_id="mysql_weather")
        rows = hook.get_records(
            "SELECT city, COUNT(*) FROM weather_current GROUP BY city ORDER BY city"
        )
        for city, count in rows:
            print(f"{city}: {count} rows")
        print(f"✅ Connected to MySQL as airflow_etl. Cities found: {len(rows)}")

    check_mysql()


test_mysql_connection()