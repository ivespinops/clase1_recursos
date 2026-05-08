"""
covid_chile_solucion.py — Solución del laboratorio guiado de la Clase 1.

Pipeline ETL completo:
  descargar -> filtrar_chile -> media_movil

NO subas este archivo al repo de los alumnos hasta DESPUÉS de la actividad.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import os
import pandas as pd
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator


URL = "https://covid.ourworldindata.org/data/owid-covid-data.csv"
DATA_DIR = "/opt/airflow/data"

default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}


def descargar(**context) -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    print(f"[descargar] Descargando {URL} ...")
    r = requests.get(URL, timeout=180)
    r.raise_for_status()
    out = f"{DATA_DIR}/owid_raw.csv"
    with open(out, "wb") as f:
        f.write(r.content)
    print(f"[descargar] OK — {len(r.content)/1e6:.2f} MB en {out}")


def filtrar_chile(**context) -> None:
    df = pd.read_csv(f"{DATA_DIR}/owid_raw.csv")
    chile = df[df["location"] == "Chile"].copy()
    chile = chile.sort_values("date").reset_index(drop=True)
    out = f"{DATA_DIR}/chile.csv"
    chile.to_csv(out, index=False)
    print(f"[filtrar_chile] {len(chile)} filas de Chile guardadas en {out}")


def media_movil(**context) -> None:
    df = pd.read_csv(f"{DATA_DIR}/chile.csv")
    df = df.sort_values("date")
    df["mm7"] = df["new_cases"].rolling(7).mean().round(1)
    out_df = df[["date", "new_cases", "mm7"]].copy()
    out = f"{DATA_DIR}/chile_mm7.csv"
    out_df.to_csv(out, index=False)
    print(f"[media_movil] Calculada mm7 para {len(out_df)} filas. Archivo: {out}")
    print(out_df.tail(10))


with DAG(
    dag_id="covid_chile_solucion",
    description="Solución del lab Clase 1 — datos COVID OWID",
    default_args=default_args,
    start_date=datetime(2026, 5, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["lab", "covid", "solucion", "modulo5"],
) as dag:

    t1 = PythonOperator(task_id="descargar",     python_callable=descargar)
    t2 = PythonOperator(task_id="filtrar_chile", python_callable=filtrar_chile)
    t3 = PythonOperator(task_id="media_movil",   python_callable=media_movil)

    t1 >> t2 >> t3
