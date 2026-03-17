.PHONY: install dev test lint build clean docker-build docker-up docker-down run frontend

install:
	python -m pip install -e .

dev:
	python -m pip install -e ".[dev]"

test:
	python -m pytest tests/ -v --tb=short

test-cov:
	python -m pytest tests/ -v --cov=nexus_mq --cov-report=html

lint:
	ruff check nexus_mq/ tests/
	mypy nexus_mq/

build:
	python -m build

clean:
	rm -rf build/ dist/ *.egg-info .pytest_cache .coverage htmlcov .mypy_cache
	find . -type d -name __pycache__ -exec rm -rf {} +

docker-build:
	docker-compose build

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down -v

run:
	python -m nexus_mq.cli --node-id 1 --port 9400 --admin-port 8400

run-cluster:
	python -m nexus_mq.cli --node-id 1 --port 9400 --admin-port 8400 --peers localhost:9401,localhost:9402 &
	python -m nexus_mq.cli --node-id 2 --port 9401 --admin-port 8401 --peers localhost:9400,localhost:9402 &
	python -m nexus_mq.cli --node-id 3 --port 9402 --admin-port 8402 --peers localhost:9400,localhost:9401 &

frontend:
	cd frontend && npm install && npm run build

frontend-dev:
	cd frontend && npm run dev
