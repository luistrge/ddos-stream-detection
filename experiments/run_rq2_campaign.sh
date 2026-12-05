#!/bin/bash
# RQ2 campaign chain: costmodel -> benign -> flood. Logs: results/logs/<config>.log; done markers: results/markers/<config>.done
# (content = exit code + end time) and results/markers/p5_rq2_ALL.done at the end.
cd "$(dirname "$0")/.." || exit 1
export PYTHONPATH=src:.
for c in p5_rq2_costmodel p5_rq2_benign p5_rq2_flood; do
  echo "$(date -u +%FT%TZ) start" > "results/markers/$c.started"
  uv run python -m streaming.bench "experiments/configs/$c.yaml" > "results/logs/$c.log" 2>&1
  echo "exit=$? end=$(date -u +%FT%TZ)" > "results/markers/$c.done"
done
echo "end=$(date -u +%FT%TZ)" > results/markers/p5_rq2_ALL.done
