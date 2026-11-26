.PHONY: test test-all download build validate chart trace

PYTHON ?= .venv/bin/python
PYTEST ?= .venv/bin/pytest

test:
	$(PYTEST) -m "not realdata" -v

test-all:
	$(PYTEST) -v

download:
	$(PYTHON) -m nport_panel.download phase0
	$(PYTHON) -m nport_panel.download phase2-ziplime

build:
	$(PYTHON) -m nport_panel.pipeline --start 2020Q1 --end 2025Q4

validate:
	$(PYTHON) scripts/generate_panel_validation.py

chart:
	$(PYTHON) examples/make_readme_chart.py

trace:
	$(PYTHON) examples/mdy_teledyne_trace.py
