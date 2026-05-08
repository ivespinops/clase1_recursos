"""
ventas_diarias.py — DAG demo principal de la Clase 1 del Módulo 5.

Pipeline ETL de ventas diarias:
  extraer  ->  validar  ->  transformar  ->  cargar  ->  notificar

Características que muestra:
  - PythonOperator y BashOperator
  - Paso de información entre tareas vía XCom (return + xcom_pull)
  - Reintentos configurables (default_args.retries)
  - Uso de logical_date (context['ds']) para idempotencia por fecha
  - Validación con assert que dispara fallo si los datos son inválidos
  - Tags para organización en la UI
"""
from __future__ import annotations

from datetime import datetime, timedelta
import pandas as pd

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


# =============================================================================
#  Configuración por defecto compartida por todas las tareas del DAG
# =============================================================================
default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,        # cambiar a True cuando configuren SMTP
    "email": ["data@empresa.cl"],
}


# =============================================================================
#  Funciones Python que ejecutará cada tarea
# =============================================================================
def extraer_ventas(**context) -> dict:
    """Simula la extracción desde una API. Devuelve metadata para XCom."""
    fecha = context["ds"]  # logical_date como YYYY-MM-DD
    df = pd.DataFrame(
        {
            "fecha":    [fecha] * 4,
            "producto": ["A", "B", "C", "D"],
            "monto":    [12000, 8500, 23000, 5000],
        }
    )
    out = f"/opt/airflow/data/ventas_raw_{fecha}.csv"
    df.to_csv(out, index=False)
    print(f"[extraer] Extraídas {len(df)} filas a {out}")
    # Lo que retorna se guarda automáticamente en XCom
    return {"archivo": out, "filas": len(df)}


def validar_ventas(**context) -> None:
    """Valida calidad básica de los datos. Si algo está mal, lanza excepción."""
    info = context["ti"].xcom_pull(task_ids="extraer")
    df = pd.read_csv(info["archivo"])

    # Reglas de negocio: si alguna falla, la tarea (y por ende la rama) falla
    assert df["monto"].min() > 0, "Hay montos no positivos"
    assert df["producto"].notna().all(), "Hay producto vacío"
    assert df["monto"].max() < 1_000_000, "Hay monto sospechosamente alto"

    print(f"[validar] OK — {len(df)} filas validadas")


def transformar_ventas(**context) -> str:
    """Calcula monto neto (sin IVA 19%) y categoriza productos."""
    info = context["ti"].xcom_pull(task_ids="extraer")
    df = pd.read_csv(info["archivo"])

    df["monto_neto"] = (df["monto"] / 1.19).round(0)
    df["categoria"] = df["producto"].map(
        {"A": "X", "B": "Y", "C": "X", "D": "Z"}
    )

    fecha = context["ds"]
    out = f"/opt/airflow/data/ventas_clean_{fecha}.csv"
    df.to_csv(out, index=False)
    print(f"[transformar] Escritas {len(df)} filas en {out}")
    print(df.head())
    return out


def cargar_ventas(**context) -> None:
    """Simula la carga al data warehouse. En la vida real: df.to_sql(...)."""
    archivo = context["ti"].xcom_pull(task_ids="transformar")
    df = pd.read_csv(archivo)
    print(f"[cargar] Cargando {len(df)} filas al warehouse")
    print(df)


# =============================================================================
#  Definición del DAG
# =============================================================================
with DAG(
    dag_id="ventas_diarias",
    description="Pipeline ETL de ventas diarias — Clase 1 Módulo 5",
    default_args=default_args,
    schedule_interval="0 2 * * *",       # todos los días a las 02:00
    start_date=datetime(2026, 5, 1),
    catchup=False,                       # NO reprocesar fechas pasadas
    max_active_runs=1,                   # un solo run activo a la vez
    tags=["ventas", "diario", "modulo5"],
) as dag:

    t1 = PythonOperator(
        task_id="extraer",
        python_callable=extraer_ventas,
    )

    t2 = PythonOperator(
        task_id="validar",
        python_callable=validar_ventas,
    )

    t3 = PythonOperator(
        task_id="transformar",
        python_callable=transformar_ventas,
    )

    t4 = PythonOperator(
        task_id="cargar",
        python_callable=cargar_ventas,
    )

    t5 = BashOperator(
        task_id="notificar",
        bash_command='echo "[notificar] OK $(date -u)" >> /opt/airflow/data/runs.log',
    )

    # Definir el flujo de dependencias
    t1 >> t2 >> t3 >> t4 >> t5
