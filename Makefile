.PHONY: help build up down logs clean monitor test

help:
	@echo "Stock Anomaly Detection Pipeline - Commands"
	@echo "============================================"
	@echo "make build      - Build all Docker images"
	@echo "make up         - Start the entire pipeline"
	@echo "make down       - Stop all services"
	@echo "make logs       - View logs from all services"
	@echo "make clean      - Stop services and remove volumes"
	@echo "make monitor    - Monitor pipeline performance"
	@echo "make test       - Run tests"
	@echo "make restart    - Restart all services"

build:
	@echo "Building Docker images..."
	docker-compose build

up:
	@echo "Starting pipeline..."
	docker-compose up -d
	@echo "Pipeline started!"
	@echo "Dashboard: http://localhost:8050"
	@echo "Kafka: localhost:9092"
	@echo "PostgreSQL: localhost:5432"

down:
	@echo "Stopping pipeline..."
	docker-compose down

logs:
	docker-compose logs -f

clean:
	@echo "Cleaning up..."
	docker-compose down -v
	@echo "Cleaned up!"

monitor:
	@echo "Fetching performance metrics..."
	python3 scripts/monitor.py

monitor-continuous:
	@echo "Starting continuous monitoring (Ctrl+C to stop)..."
	python3 scripts/monitor.py --continuous

restart:
	@echo "Restarting pipeline..."
	docker-compose down
	docker-compose up -d
	@echo "Pipeline restarted!"

status:
	@echo "Service Status:"
	docker-compose ps
