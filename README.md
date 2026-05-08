# Clase 1 — Recursos prácticos

Carpeta con todo lo necesario para ejecutar la **Clase 1 del Módulo 5** sin instalar Airflow a mano.

## Estructura

```
clase1_recursos/
├── docker-compose.yaml          # Stack completo de Airflow (CeleryExecutor)
├── .env.example                 # Variables de entorno (copiar a .env)
├── Makefile                     # Atajos: make up, make logs, make ps, make down
├── requirements.txt             # Dependencias Python para correr fuera de Docker
├── README.md                    # (este archivo)
├── INSTRUCTIONS_LAB.md          # Guion paso a paso del laboratorio en clase
├── dags/
│   ├── ventas_diarias.py        # DAG demo principal (se muestra en vivo)
│   ├── covid_chile.py           # Esqueleto del lab (alumnos completan)
│   ├── covid_chile_solucion.py  # Solución del lab (mostrar al final)
│   └── tipo_cambio_clp.py       # Tarea para casa: pipeline diario CLP/USD
├── luigi/
│   └── pipeline_luigi.py        # Mismo pipeline pero en Luigi
├── data/                        # Volumen para CSVs y SQLite (vacío al inicio)
├── logs/                        # Logs de Airflow (los crea él solo)
└── plugins/                     # Plugins custom (vacío)
```

## Requisitos previos

- Docker Desktop instalado y corriendo
- 4 GB de RAM libres mínimo para Docker
- Puertos 8080 y 5432 disponibles
- Linux/Mac: usuario con permisos para `chown`. En Windows usar WSL2.

## Setup paso a paso

### 1) Variables de entorno

```bash
cp .env.example .env

# En Linux/Mac, agrega tu UID al .env para evitar problemas de permisos:
echo "AIRFLOW_UID=$(id -u)" >> .env

# En Windows con WSL2 puedes dejar AIRFLOW_UID=50000.
```

### 2) Inicializar la metadata DB (solo la primera vez)

```bash
make init
# o sin make:
docker compose up airflow-init
```

Espera unos 1–2 minutos hasta que termine. Verás un mensaje "exited with code 0".

### 3) Levantar todos los servicios

```bash
make up
# o sin make:
docker compose up -d
```

Esperar ~30 s a que el webserver esté listo. Luego:

- UI: http://localhost:8080
- Usuario: `airflow`
- Password: `airflow`

### 4) Verificar que los DAGs aparecen

```bash
make ps        # ver estado de los contenedores
make test      # listar DAGs detectados por Airflow
make logs      # seguir los logs en vivo (Ctrl+C para salir)
```

En la UI deberías ver al menos:

- `ventas_diarias`
- `covid_chile`
- `covid_chile_solucion`
- `tipo_cambio_clp_usd`

Activa cada DAG con el toggle de la izquierda y dispáralo manualmente con
"Trigger DAG" para verlo correr.

## Comandos útiles

```bash
make help         # lista de targets disponibles
make logs         # logs en vivo
make shell        # shell dentro del scheduler para ejecutar comandos airflow
make clean        # apaga TODO y borra volúmenes (incluida la BD de metadata)
```

Dentro de `make shell` puedes:

```bash
airflow dags list
airflow dags trigger ventas_diarias
airflow tasks test ventas_diarias extraer 2026-05-08
airflow tasks list ventas_diarias --tree
```

## Probar Luigi (sin Docker)

```bash
python -m venv venv
source venv/bin/activate              # Linux/Mac
# venv\Scripts\activate               # Windows
pip install -r requirements.txt
python luigi/pipeline_luigi.py
```

Si lo corres dos veces seguidas, verás que la segunda vez NO hace nada (los
targets ya existen). Para forzar reproceso, borra `/tmp/luigi/`.

## Resolución de problemas

### "Permission denied" en logs/ o dags/

Linux/Mac: ejecuta `sudo chown -R $(id -u):0 logs dags plugins data` antes
del primer `make init`.

### Los DAGs no aparecen en la UI

- Verifica que el archivo .py está en `dags/`.
- Espera 30 s (es lo que demora el scheduler en re-escanear).
- Revisa `make logs` para ver errores de import.
- Ejecuta `make test` para forzar la validación.

### Docker se queda sin RAM

Reduce los servicios: comenta el bloque `airflow-triggerer` y/o
`airflow-worker` en `docker-compose.yaml`. Pero ten en cuenta que con
`SequentialExecutor` solo puedes correr una tarea a la vez.

### Para apagar todo

```bash
make down            # apaga, mantiene datos
make clean           # apaga y borra volúmenes (irreversible)
```

## Próxima clase

En la Clase 2 vamos a construir una API con FastAPI. Si pueden, dejen
preinstalado:

```bash
pip install fastapi 'uvicorn[standard]' sqlalchemy 'pydantic[email]'
```
