.PHONY: help build run test clean docker-build docker-run docker-stop docker-logs install-deps

help: ## Show this help message
	@echo "Pub/Sub System - Available Commands:"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

install-deps: ## Install Python dependencies
	pip install -r requirements.txt

run: ## Run the server locally
	python pubsub_server.py

test: ## Run the test client
	python test_client.py

clean: ## Clean up Python cache files
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	find . -type d -name "*.egg-info" -delete

docker-build: ## Build Docker image
	docker build -t pubsub-server .

docker-run: ## Run Docker container
	docker run -d -p 8080:8080 --name pubsub pubsub-server

docker-stop: ## Stop and remove Docker container
	docker stop pubsub || true
	docker rm pubsub || true

docker-logs: ## View Docker container logs
	docker logs -f pubsub

docker-compose-up: ## Start services with Docker Compose
	docker-compose up -d

docker-compose-down: ## Stop services with Docker Compose
	docker-compose down

docker-compose-logs: ## View logs with Docker Compose
	docker-compose logs -f

build-and-test: install-deps test ## Install dependencies and run tests

docker-full: docker-build docker-run ## Build and run with Docker

compose-full: docker-compose-up ## Start with Docker Compose

