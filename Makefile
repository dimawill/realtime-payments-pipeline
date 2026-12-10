.PHONY: install test run dashboard all clean

install:
	pip install -e ".[dev]"

test:
	pytest -q

run:
	rtpipeline run --out results.json

dashboard: run
	rtpipeline dashboard --results results.json --out dashboard/index.html

all: test dashboard

clean:
	rm -rf .pytest_cache build *.egg-info src/*.egg-info results.json
