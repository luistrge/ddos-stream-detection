SHELL := /bin/bash
PY := uv run python
CONFIG ?=
export JAVA_HOME ?= /opt/homebrew/opt/openjdk@17

.PHONY: bench help test test-all lint data sim stream up down figures paper paper-es clean-aux

help:
	@grep -E '^[a-z-]+:' Makefile | cut -d: -f1

test:            ## fast tests (synthetic fixtures)
	uv run pytest -q

test-all:        ## incl. spark and real-data tests
	uv run pytest -q -m "" 

lint:
	uv run ruff check .

data:            ## CSV (data/raw zips) -> Parquet (data/processed)
	$(PY) -m ddos.io --raw data/raw --interim data/interim --out data/processed

sim:             ## make sim CONFIG=experiments/configs/x.yaml
	$(PY) -m ddos.run $(CONFIG)

up:            ## WORKERS=N for more workers
	docker compose up -d --build --scale spark-worker=$(or $(WORKERS),1)
down:
	docker compose down -v

stream:          ## make stream CONFIG=experiments/configs/stream_x.yaml (job inside spark-driver)
	docker compose exec spark-driver /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/streaming/job.py --config /app/$(CONFIG)

bench:           ## make bench CONFIG=experiments/configs/p5_bench_smoke.yaml (RQ2 harness; plugged in!)
	PYTHONPATH=src:. $(PY) -m streaming.bench $(CONFIG)

figures:
	$(PY) -m ddos.figures

paper:           ## English paper (pdfLaTeX via latexmk; the layout was checked with this engine)
	cd paper/final && latexmk -pdf -interaction=nonstopmode paper_final.tex
paper-es:        ## Spanish version
	cd paper/final && latexmk -pdf -interaction=nonstopmode paper_final_es.tex
clean-aux:
	cd paper/final && latexmk -c paper_final.tex paper_final_es.tex
