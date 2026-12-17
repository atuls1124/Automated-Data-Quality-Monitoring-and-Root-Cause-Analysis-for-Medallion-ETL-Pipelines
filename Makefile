.PHONY: check-env test lint demo experiments dashboard clean

PYTHON := .venv/bin/python
PYTEST := .venv/bin/pytest
RUFF := .venv/bin/ruff
STREAMLIT := .venv/bin/streamlit

ifeq ($(OS),Windows_NT)
	PYTHON := .venv/Scripts/python.exe
	PYTEST := .venv/Scripts/pytest.exe
	RUFF := .venv/Scripts/ruff.exe
	STREAMLIT := .venv/Scripts/streamlit.exe
endif

check-env:
	$(PYTHON) -c "import pyspark, great_expectations, sklearn, scipy, statsmodels, streamlit, sqlalchemy, yaml; print('Environment OK')"

test:
	$(PYTEST) --cov=src --cov=faults --cov-report=term-missing

lint:
	$(RUFF) check src faults tests scripts

demo:
	$(PYTHON) scripts/demo.py

experiments:
	$(PYTHON) scripts/run_experiments.py

dashboard:
	$(STREAMLIT) run src/dashboard/app.py

clean:
	rm -rf .pytest_cache .ruff_cache htmlcov .coverage
