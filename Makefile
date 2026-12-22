.PHONY: up down reset topics neo4j-init seed-security-master test postgres-init api

up:
	docker compose up -d

down:
	docker compose down

reset:
	docker compose down -v

topics:
	docker compose run --rm kafka-topics-init

neo4j-init:
	docker exec -i cascade-neo4j cypher-shell -u neo4j -p cascade_local_dev \
		< neo4j/init/001_constraints.cypher

seed-security-master:
	cd services/security_master_loader && python load.py --csv seed_data/security_master_sample.csv

test:
	cd services && pytest -v

postgres-init:
	docker exec -i cascade-postgres psql -U cascade -d cascade < postgres/init/003_resolved_news.sql

api:
	uvicorn services.api.app:app --port 8000
