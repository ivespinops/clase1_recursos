# Makefile — atajos para la Clase 1
# Uso: make <target>

.PHONY: help init up down restart logs ps clean ui shell test

help:
	@echo "Targets disponibles:"
	@echo "  make init     -> inicializa la metadata DB (solo la primera vez)"
	@echo "  make up       -> levanta Airflow en segundo plano"
	@echo "  make down     -> apaga Airflow (mantiene volúmenes)"
	@echo "  make restart  -> reinicia los servicios"
	@echo "  make logs     -> sigue los logs en vivo"
	@echo "  make ps       -> muestra el estado de los contenedores"
	@echo "  make ui       -> abre la UI en el navegador (Linux/Mac)"
	@echo "  make shell    -> abre una shell dentro del scheduler"
	@echo "  make test     -> ejecuta airflow dags list para validar sintaxis"
	@echo "  make clean    -> apaga y BORRA volúmenes (cuidado: datos perdidos)"

init:
	docker compose up airflow-init

up:
	docker compose up -d
	@echo ""
	@echo "Airflow levantado. Esperando ~30 s a que el webserver esté listo..."
	@echo "UI: http://localhost:8080  (usuario: airflow, password: airflow)"

down:
	docker compose down

restart:
	docker compose restart airflow-scheduler airflow-webserver airflow-worker

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

ui:
	@command -v xdg-open >/dev/null && xdg-open http://localhost:8080 || \
		command -v open >/dev/null && open http://localhost:8080 || \
		echo "Abre manualmente http://localhost:8080"

shell:
	docker compose exec airflow-scheduler bash

test:
	docker compose exec airflow-scheduler airflow dags list

clean:
	docker compose down --volumes --remove-orphans
	@echo "Volúmenes eliminados. Próxima vez ejecuta 'make init' primero."
