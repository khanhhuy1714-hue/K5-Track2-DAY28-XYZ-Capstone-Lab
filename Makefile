.PHONY: init-env models up test verify stop status
PYTHON ?= python3

init-env models up verify stop status:
	$(PYTHON) scripts/lab.py $@

test:
	$(PYTHON) scripts/acceptance.py
