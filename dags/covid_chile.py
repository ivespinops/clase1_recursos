"""
covid_chile.py — Esqueleto del laboratorio guiado de la Clase 1.

Objetivo del ejercicio:
  Construir un DAG que:
    1) descarga el CSV histórico de COVID-19 de Our World In Data,
    2) filtra solo las filas de Chile,
    3) calcula la media móvil de 7 días sobre new_cases,
    4) guarda un CSV limpio en /opt/airflow/data/.

Tiempo objetivo: 20 minutos en clase.

INSTRUCCIONES:
  - Completa los TODO de cada función.
  - Define las dependencias entre tareas al final.
  - Si te atascas, mira covid_chile_solucion.py.
"""
from __future__ import annotations

from datetime import datetime
import pandas as pd
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator


URL = "https://covid.ourworldindata.org/data/owid-covid-data.csv"
DATA_DIR = "/opt/airflow/data"


def descargar(**context) -> None:
    """TODO: descargar URL y guardar en {DATA_DIR}/owid_raw.csv."""
    # PISTA: usa requests.get() con un timeout razonable (ej: 120 s) y
    # escribe el contenido en un archivo en modo binario.
    pass


def filtrar_chile(**context) -> None:
    """TODO: leer raw, filtrar location == 'Chile', guardar chile.csv."""
    # PISTA: pd.read_csv() y luego boolean indexing.
    pass


def media_movil(**context) -> None:
    """TODO: calcular media móvil de 7 días de new_cases en una columna 'mm7'.
    Guardar el resultado con columnas [date, new_cases, mm7] en chile_mm7.csv.
    """
    # PISTA: ordena por fecha, usa rolling(7).mean() y luego selecciona columnas.
    pass


with DAG(
    dag_id="covid_chile",
    description="Lab Clase 1 - pipeline ETL con datos COVID OWID",
    start_date=datetime(2026, 5, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["lab", "covid", "modulo5"],
) as dag:

    # TODO: definir t1, t2, t3 con PythonOperator y conectar dependencias
    pass
