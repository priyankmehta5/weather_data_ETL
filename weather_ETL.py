import pandas as pd
import requests
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime

@task
def extract(latitude, longitude):
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "past_days": 60,
        "forecast_days": 0,
        "daily": ["temperature_2m_max","temperature_2m_min","precipitation_sum","weather_code"],
        "timezone": "America/Los_Angeles"
    }
    r = requests.get(url, params=params)
    r.raise_for_status()
    return r.json()

@task
def transform(raw_data, latitude, longitude):
    daily = raw_data["daily"]
    df = pd.DataFrame({
        "latitude": latitude,
        "longitude": longitude,
        "date": pd.to_datetime(daily["time"]),
        "temp_max": daily["temperature_2m_max"],
        "temp_min": daily["temperature_2m_min"],
        "precipitation": daily["precipitation_sum"],
        "weather_code": daily["weather_code"],
    })
    return df

@task
def load(target_table, records):
    import logging
    logger = logging.getLogger(__name__)

    hook = SnowflakeHook(snowflake_conn_id="snowflake_con")
    conn = hook.get_conn()
    cur = conn.cursor()
    try:
        cur.execute("BEGIN")
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {target_table} (
                latitude FLOAT,
                longitude FLOAT,
                date DATE,
                temp_max FLOAT,
                temp_min FLOAT,
                precipitation FLOAT,
                weather_code VARCHAR(3),
                PRIMARY KEY (latitude, longitude, date)
            )
        """)
        cur.execute(f"DELETE FROM {target_table}")

        for _, r in records.iterrows():
            cur.execute(
                f"""INSERT INTO {target_table}
                    (latitude, longitude, date, temp_max, temp_min, precipitation, weather_code)
                    VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (
                    float(r["latitude"]), float(r["longitude"]),
                    r["date"].date(), float(r["temp_max"]), float(r["temp_min"]),
                    float(r["precipitation"]), str(r["weather_code"])
                ),
            )

        cur.execute("COMMIT")

        msg = f"Loaded {len(records)} records into {target_table}"
        print(msg)              
        logger.info(msg)

    except Exception:
        cur.execute("ROLLBACK")
        raise
    finally:
        cur.close()
        conn.close()

with DAG(
    dag_id="WeatherData_ETL",
    start_date=datetime(2026, 3, 4),
    catchup=False,
    schedule="30 2 * * *",
    tags=["ETL"],
) as dag:

    lat = float(Variable.get("LATITUDE"))
    lon = float(Variable.get("LONGITUDE"))
    target_table = "raw.weather_data_hw5"

    raw = extract(lat, lon)
    df = transform(raw, lat, lon)
    load(target_table, df)