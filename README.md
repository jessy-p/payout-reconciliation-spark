# Payout reconciliation on Spark

An exercise I designed and built with Claude Code to get hands-on with PySpark, Spark SQL,
Delta Lake and Databricks.

It computes expected daily merchant payouts from a messy payment event feed, reconciles them
against a processor's settlement reports, and explains every difference.

- [PROBLEM.md](PROBLEM.md): the challenge
- [SOLUTION.md](SOLUTION.md): approach and results

## Run the tests locally
Requires Python 3.12 and Java 17.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest
```
