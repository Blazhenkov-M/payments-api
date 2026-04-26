.PHONY: help install run-api up start down restart logs ps test smoke lint compose-check migrate

DEFAULT_GOAL := help

help: ## Показать список доступных команд
	@printf "\nДоступные команды:\n\n"
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'
	@printf "\nБыстрый старт: \033[36mmake up\033[0m\n\n"

install: ## Установить Python-зависимости локально
	python3 -m pip install -r requirements.txt

run-api: ## Запустить API локально без Docker
	uvicorn app.main:app --reload

up: ## Поднять все сервисы в фоне, собрать образы и показать URL
	docker compose up --build -d
	@printf "\nСервисы подняты:\n"
	@printf "  API:              http://localhost:8000\n"
	@printf "  Swagger UI:       http://localhost:8000/docs\n"
	@printf "  RabbitMQ UI:      http://localhost:15672\n"
	@printf "  PostgreSQL:       localhost:5432\n\n"
	@docker compose ps

start: up ## Алиас для make up

down: ## Остановить и удалить контейнеры
	docker compose down

restart: ## Перезапустить все сервисы
	docker compose down
	docker compose up --build -d
	@docker compose ps

logs: ## Открыть логи всех сервисов
	docker compose logs -f

ps: ## Показать состояние контейнеров
	docker compose ps

compose-check: ## Проверить валидность docker compose конфигурации
	docker compose config >/dev/null
	@printf "docker compose config: OK\n"

migrate: ## Применить миграции Alembic локально
	alembic upgrade head

test: ## Запустить тесты
	python3 -m pytest

smoke: ## Проверить, что API отвечает по /health
	python3 -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8000/health').read().decode())"

lint: ## Быстрая проверка синтаксиса Python файлов
	python3 -m compileall app tests alembic
