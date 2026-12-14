PYTHON ?= python3

.PHONY: install run offline clean

install:
	$(PYTHON) -m pip install -r requirements.txt

run:
	$(PYTHON) run.py "https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html" --download-images

offline:
	$(PYTHON) run.py --html page.html --url "https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html" --no-comments

clean:
	rm -rf output __pycache__ crawler/__pycache__
