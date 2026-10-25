# Linux / WSL targets. On Windows without make, use scripts/*.ps1.
PY ?= python
SET ?= core

.PHONY: setup test data index check select phase0 smoke compare

setup:
	cd bench && $(PY) -m pip install -e ".[timesfm,dev]"

test:
	cd bench && $(PY) -m pytest -q

data:
	$(PY) -m calm_bench download
	$(PY) -m calm_bench index

check:
	$(PY) -m calm_bench check-paper

select:
	$(PY) -m calm_bench select

phase0:
	$(PY) -m calm_bench phase0 --set $(SET)

smoke:
	$(PY) -m calm_bench baseline --set $(SET) --forecaster naive

compare:
	$(PY) -m calm_bench compare
