.PHONY: up down logs seed seed-direct test query stats health

up:
	docker-compose up --build -d

down:
	docker-compose down

logs:
	docker-compose logs -f pipeline producer api

seed:
	docker-compose exec api python scripts/seed.py

seed-direct:
	docker-compose exec api python scripts/seed.py --direct

test:
	pytest tests/ -v

health:
	curl -s localhost:8000/health

stats:
	curl -s localhost:8000/stats

query:
	curl -s -X POST localhost:8000/query -H "Content-Type: application/json" \
		-d '{"query": "recent machine learning and LLM work", "top_k": 5}'
