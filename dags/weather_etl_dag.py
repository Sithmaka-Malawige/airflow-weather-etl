import logging
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow.sdk import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook

log = logging.getLogger(__name__)

CITIES = {
    "Colombo":      (6.93, 79.85),
    "Kandy":        (7.29, 80.63),
    "Nuwara Eliya": (6.97, 80.78),
    "Jaffna":       (9.66, 80.02),
    "Galle":        (6.03, 80.22),
}
API_URL = "https://api.open-meteo.com/v1/forecast"
TZ = "Asia/Colombo"

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=5),
}


@dag(
    dag_id="weather_etl",
    start_date=datetime(2026, 12, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    default_args=default_args,
    tags=["weather", "etl", "mysql"],
)
def weather_etl():

    @task
    def extract() -> list[dict]:
        rows = []
        for city, (lat, lon) in CITIES.items():
            r = requests.get(
                API_URL,
                params={
                    "latitude": lat,
                    "longitude": lon,
                    "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,rain",
                    "timezone": TZ,
                },
                timeout=10,
            )
            r.raise_for_status()
            row = r.json()["current"]
            row["city"] = city
            row["timezone"] = TZ
            rows.append(row)
            log.info("Extracted %s at %s", city, row["time"])
        return rows

    @task
    def transform(rows: list[dict]) -> list[dict]:
        df = pd.DataFrame(rows).rename(columns={"interval": "interval_sec"})
        cols = ["city", "time", "interval_sec", "temperature_2m",
                "relative_humidity_2m", "wind_speed_10m", "rain", "timezone"]
        df = df[cols].copy()
        df["time"] = pd.to_datetime(df["time"]).dt.strftime("%Y-%m-%d %H:%M:%S")
        df = df.astype(object).where(df.notna(), None)
        records = df.to_dict(orient="records")
        log.info("Transformed %d rows", len(records))
        return records

    @task
    def load(records: list[dict]) -> None:
        sql = """
            INSERT INTO weather_current
                (city, time, interval_sec, temperature_2m, relative_humidity_2m,
                 wind_speed_10m, rain, timezone)
            VALUES
                (%(city)s, %(time)s, %(interval_sec)s, %(temperature_2m)s,
                 %(relative_humidity_2m)s, %(wind_speed_10m)s, %(rain)s, %(timezone)s)
            AS new
            ON DUPLICATE KEY UPDATE
                interval_sec = new.interval_sec,
                temperature_2m = new.temperature_2m,
                relative_humidity_2m = new.relative_humidity_2m,
                wind_speed_10m = new.wind_speed_10m,
                rain = new.rain,
                loaded_at = CURRENT_TIMESTAMP
        """
        hook = MySqlHook(mysql_conn_id="mysql_weather")
        conn = hook.get_conn()
        try:
            cur = conn.cursor()
            cur.executemany(sql, records)
            conn.commit()
            cur.close()
        finally:
            conn.close()
        log.info("Upserted %d rows into weather_current", len(records))

    load(transform(extract()))


weather_etl()