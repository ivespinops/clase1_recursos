# Laboratorio guiado — Clase 1 (20 minutos)

> Construir un DAG en Airflow que descarga datos de COVID-19 de Our World In
> Data, filtra Chile y calcula la media móvil de 7 días sobre los nuevos
> casos. Trabajo en parejas, en clase.

## Antes de empezar

- El stack docker-compose ya debe estar levantado (`make up`).
- La UI accesible en http://localhost:8080.
- El archivo `dags/covid_chile.py` está disponible y tiene los TODO marcados.

## Paso 1 — descargar (5 min)

Abrir `dags/covid_chile.py`. Implementar la función `descargar`:

```python
def descargar(**context):
    import os
    os.makedirs(DATA_DIR, exist_ok=True)
    r = requests.get(URL, timeout=180)
    r.raise_for_status()
    with open(f"{DATA_DIR}/owid_raw.csv", "wb") as f:
        f.write(r.content)
    print(f"OK — {len(r.content)/1e6:.2f} MB descargados")
```

Guardar y esperar a que aparezca el DAG en la UI.

## Paso 2 — filtrar Chile (5 min)

```python
def filtrar_chile(**context):
    df = pd.read_csv(f"{DATA_DIR}/owid_raw.csv")
    chile = df[df["location"] == "Chile"].copy().sort_values("date")
    chile.to_csv(f"{DATA_DIR}/chile.csv", index=False)
    print(f"OK — {len(chile)} filas de Chile")
```

## Paso 3 — media móvil (5 min)

```python
def media_movil(**context):
    df = pd.read_csv(f"{DATA_DIR}/chile.csv")
    df = df.sort_values("date")
    df["mm7"] = df["new_cases"].rolling(7).mean().round(1)
    df[["date", "new_cases", "mm7"]].to_csv(
        f"{DATA_DIR}/chile_mm7.csv", index=False
    )
    print(df[["date", "new_cases", "mm7"]].tail(10))
```

## Paso 4 — definir el DAG y dependencias (3 min)

Al final del archivo, dentro del `with DAG(...)`:

```python
t1 = PythonOperator(task_id="descargar",     python_callable=descargar)
t2 = PythonOperator(task_id="filtrar_chile", python_callable=filtrar_chile)
t3 = PythonOperator(task_id="media_movil",   python_callable=media_movil)
t1 >> t2 >> t3
```

## Paso 5 — disparar y verificar (2 min)

1. En la UI activar el DAG `covid_chile` con el toggle.
2. "Trigger DAG" en la esquina superior derecha.
3. Vista Graph: ver las tres tareas pasar a verde una por una.
4. Click en `media_movil` → Logs: comprobar que la última columna `mm7`
   tiene números razonables (no NaN para los últimos 7+ días).
5. Verificar el archivo `data/chile_mm7.csv` con `make shell` y `head`:

```bash
make shell
head /opt/airflow/data/chile_mm7.csv
exit
```

## Variantes para discutir si sobra tiempo

- ¿Cómo agregarías una tarea de **validación** entre `filtrar_chile` y
  `media_movil` que falle si Chile tiene menos de 100 filas?
- ¿Cómo lo **paralelizarías** si fueran 10 países en lugar de uno solo?
- ¿Qué cambiarías si el archivo OWID **pesara 5 GB**? (Pista: lectura por
  chunks o pasar a Spark.)
- ¿Cómo **reintentarías solo `descargar`** sin volver a correr el resto?
- ¿Qué partes son **idempotentes** y cuáles no? ¿Cómo las harías
  idempotentes?

## Solución completa

Está en `dags/covid_chile_solucion.py`. Mostrarla solo después de la
actividad para que cada pareja resuelva por su cuenta.
