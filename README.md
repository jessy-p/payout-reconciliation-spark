# Payout reconciliation on Spark

A take-home style exercise: compute expected daily merchant payouts from a messy payment event feed,
reconcile them against a processor's settlement reports, and explain every difference.
Built with PySpark, Delta Lake and Databricks; tested with pytest in GitHub Actions.

- [PROBLEM.md](PROBLEM.md): the challenge
- [SOLUTION.md](SOLUTION.md): approach and results

## Run the tests locally
Requires Python 3.12 and Java 17.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest
```
