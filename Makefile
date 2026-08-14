# Makefile
.PHONY: install data pipeline test lint app clean

install:
	pip install -r requirements.txt

data:
	python -m src.mock_data

pipeline: data
	python -m src.ingestion --db data/aml.duckdb

test:
	pytest -v

lint:
	ruff check src tests dashboards

app:
	streamlit run dashboards/streamlit_app.py

clean:
	rm -rf data/aml.duckdb data/landing .pytest_cache .ruff_cache __pycache__ src/__pycache__ tests/__pycache__
