#!/usr/bin/env bash
# Run the unit tests in the Spark image (local Spark, no cluster): bash tests/run_tests.sh [test module or -k ...]
# test_serving needs Elasticsearch on the compose network (docker compose ... up -d elasticsearch); skipped otherwise.
# Uses python -m unittest; the tests are unittest classes, so pytest also runs them where it is installed.
cd "$(dirname "$0")/.."
MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W 2>/dev/null || pwd):/app" -w /app --entrypoint bash \
  -e PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip -e PYSPARK_PYTHON=python3 \
  -e PYTHONDONTWRITEBYTECODE=1 --memory 1500m $(docker network inspect compose_default >/dev/null 2>&1 && echo --network compose_default) \
  apache/spark:4.3.0-python3 \
  -c "python3 -m unittest ${*:-discover -s tests -t .} 2>&1 | grep -v -E '^(WARNING|Using Spark|Setting default log|To adjust logging|[0-9/]+ [0-9:]+ WARN)'"
