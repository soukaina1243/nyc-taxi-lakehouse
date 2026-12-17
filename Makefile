.PHONY: up down infra-local infra-azure destroy-azure test lint fmt run-month

# Démarre MinIO + Airflow, puis crée le bucket avec Terraform
up:
	docker compose up -d --build
	sleep 8
	$(MAKE) infra-local

down:
	docker compose down

infra-local:
	cd infra/terraform/local && terraform init -input=false && terraform apply -auto-approve

# Déploiement Azure (nécessite `az login` et infra/terraform/azure/terraform.tfvars)
infra-azure:
	cd infra/terraform/azure && terraform init -input=false && terraform apply

destroy-azure:
	cd infra/terraform/azure && terraform destroy

fmt:
	terraform fmt -recursive infra

test:
	python -m pytest -q

lint:
	ruff check src tests dags

# usage: make run-month MONTH=2024-01
run-month:
	docker compose exec airflow python -m lakehouse.load_zones
	docker compose exec airflow python -m lakehouse.ingest_bronze --month $(MONTH)
	docker compose exec airflow python -m lakehouse.bronze_to_silver --month $(MONTH)
	docker compose exec airflow python -m lakehouse.silver_to_gold --month $(MONTH)
