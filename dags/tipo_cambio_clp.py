"""
tipo_cambio_clp.py — DAG de la TAREA PARA CASA de la Clase 1.

Pipeline diario que consulta el tipo de cambio CLP/USD desde mindicador.cl,
valida el rango, calcula la variación porcentual respecto al día anterior y
persiste en SQLite. Incluye notificación opcional a Slack si la variación
supera el 3%.

Este archivo se entrega como referencia/base; los alumnos deben:
  - Levantar el stack docker-compose
  - Adaptar credenciales/conexiones
  - Configurar la variable de entorno SLACK_WEBHOOK (bonus)
  - Capturar las pantallas pedidas y subir todo al repo de tarea.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import json
import os
import sqlite3
import requests

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator


API_URL = "https://mindicador.cl/api/dolar"
DB_PATH = "/opt/airflow/data/tipo_cambio.db"


default_args = {
    "owner": "alumno",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
}


def descargar(**context) -> dict:
    print(f"[descargar] GET {API_URL}")
    r = requests.get(API_URL, timeout=30)
    r.raise_for_status()
    data = r.json()

    # mindicador devuelve "serie" con últimos valores
    ultimo = data["serie"][0]  # más reciente
    valor = float(ultimo["valor"])
    fecha = ultimo["fecha"][:10]
    print(f"[descargar] {fecha} CLP/USD = {valor}")
    return {"fecha": fecha, "valor": valor}


def validar(**context) -> None:
    info = context["ti"].xcom_pull(task_ids="descargar")
    valor = info["valor"]
    if not (600 <= valor <= 1500):
        raise AirflowException(f"Valor fuera de rango razonable: {valor}")
    print(f"[validar] OK — {valor} en rango")


def transformar(**context) -> dict:
    info = context["ti"].xcom_pull(task_ids="descargar")

    # leer último valor previo de SQLite (si existe) para calcular variación
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS tipo_cambio (
            fecha TEXT PRIMARY KEY,
            valor REAL NOT NULL,
            variacion_pct REAL
        )
        """
    )
    cur.execute(
        "SELECT valor FROM tipo_cambio WHERE fecha < ? ORDER BY fecha DESC LIMIT 1",
        (info["fecha"],),
    )
    row = cur.fetchone()
    conn.close()

    if row:
        previo = row[0]
        variacion = round(100 * (info["valor"] - previo) / previo, 3)
    else:
        variacion = None

    print(f"[transformar] variación vs día anterior: {variacion}%")
    return {**info, "variacion_pct": variacion}


def persistir(**context) -> None:
    info = context["ti"].xcom_pull(task_ids="transformar")
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT OR REPLACE INTO tipo_cambio VALUES (?, ?, ?)",
        (info["fecha"], info["valor"], info["variacion_pct"]),
    )
    conn.commit()
    conn.close()
    print(f"[persistir] Insertado {info['fecha']} en {DB_PATH}")


def notificar_slack_si_movimiento_grande(**context) -> None:
    info = context["ti"].xcom_pull(task_ids="transformar")
    pct = info.get("variacion_pct")

    if pct is None:
        print("[slack] No hay día anterior aún; no se notifica.")
        return

    if abs(pct) <= 3.0:
        print(f"[slack] Variación {pct}% <= 3%; no se notifica.")
        return

    webhook = os.environ.get("SLACK_WEBHOOK")
    if not webhook:
        print("[slack] SLACK_WEBHOOK no configurado; saltando notificación.")
        return

    requests.post(
        webhook,
        json={
            "text": (
                f":rotating_light: Tipo de cambio CLP/USD movió {pct}% "
                f"hoy ({info['fecha']}). Valor actual: {info['valor']} CLP."
            )
        },
        timeout=10,
    )
    print(f"[slack] Notificación enviada para variación {pct}%")


with DAG(
    dag_id="tipo_cambio_clp_usd",
    description="Tarea Clase 1 — pipeline diario tipo de cambio CLP/USD",
    default_args=default_args,
    start_date=datetime(2026, 5, 1),
    schedule_interval="0 19 * * *",  # 19:00 Chile (cuando cierra el Banco Central)
    catchup=False,
    tags=["tarea", "tipo-cambio", "modulo5"],
) as dag:

    t1 = PythonOperator(task_id="descargar",   python_callable=descargar)
    t2 = PythonOperator(task_id="validar",     python_callable=validar)
    t3 = PythonOperator(task_id="transformar", python_callable=transformar)
    t4 = PythonOperator(task_id="persistir",   python_callable=persistir)
    t5 = PythonOperator(task_id="slack",       python_callable=notificar_slack_si_movimiento_grande)

    t1 >> t2 >> t3 >> t4 >> t5
