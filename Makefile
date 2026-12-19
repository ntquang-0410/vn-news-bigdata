PYTHON ?= python3

.PHONY: install setup test run offline tree categories readiness \
        services-start services-stop services-status clean

install:
	$(PYTHON) -m pip install -r requirements.txt

setup:
	./scripts/setup_local.sh

test:
	$(PYTHON) -m unittest discover -s tests -v

run:
	$(PYTHON) run.py "https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html" --download-images

offline:
	$(PYTHON) run.py --html page.html --url "https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html" --no-comments

tree:
	$(PYTHON) crawl_categories.py tree

categories:
	$(PYTHON) crawl_categories.py list "https://vnexpress.net/giao-duc" --max-pages 2

readiness:
	$(PYTHON) scripts/check_readiness.py

services-start:
	./scripts/start_services.sh

services-stop:
	./scripts/stop_services.sh

services-status:
	./scripts/status_services.sh

clean:
	rm -rf __pycache__ crawler/__pycache__ layer1_ingestion/crawler/__pycache__ scripts/__pycache__ tests/__pycache__
