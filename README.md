# Payout reconciliation on Spark

Had Claude build me an exercise to learn PySpark, Delta Lake and Databricks.

- [PROBLEM.md](PROBLEM.md): the challenge
- [SOLUTION.md](SOLUTION.md): approach and results

## Run the tests locally
Requires Python 3.12 and Java 17.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest
```
