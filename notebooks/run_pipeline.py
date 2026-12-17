# Databricks notebook source
# MAGIC %md
# MAGIC # Payout reconciliation pipeline
# MAGIC
# MAGIC Runs the pipeline in `src/pipeline.py` on Databricks: raw files in a Volume, then bronze, silver
# MAGIC and gold Delta tables in `workspace.payouts`. All logic lives in `src/`; this notebook only
# MAGIC wires the steps together and writes the tables.
# MAGIC
# MAGIC Safe to run again: the result is the same every time (see the last cell).

# COMMAND ----------

import os
import shutil
import sys

# The notebook runs from notebooks/ inside the Git folder; make src/ importable.
REPO_ROOT = os.path.abspath("..")
sys.path.append(os.path.join(REPO_ROOT, "src"))

from pipeline import (  # noqa: E402
    add_payout_date,
    dedup_events,
    expected_payouts,
    merge_into_silver,
    read_events,
    read_merchants,
    read_settlement_reports,
    reconcile,
    validate_events,
)

CATALOG, SCHEMA = "workspace", "payouts"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"


def table(name):
    return f"{CATALOG}.{SCHEMA}.{name}"


# Payout days are UTC dates.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup: schema, Volume and raw files
# MAGIC In production, files would land in the Volume from upstream (on Azure: ADLS Gen2, loaded by
# MAGIC Data Factory). Here the committed sample files are copied in from the Git folder.

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")

shutil.copytree(os.path.join(REPO_ROOT, "data"), LANDING, dirs_exist_ok=True)
display(dbutils.fs.ls(LANDING))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: raw data as delivered

# COMMAND ----------

read_events(spark, f"{LANDING}/events").write.mode("overwrite").saveAsTable(table("bronze_events"))
read_merchants(spark, f"{LANDING}/merchants.csv").write.mode("overwrite").saveAsTable(table("bronze_merchants"))
read_settlement_reports(spark, f"{LANDING}/settlement_reports").write.mode("overwrite").saveAsTable(
    table("bronze_settlement_reports")
)

bronze = spark.table(table("bronze_events"))
merchants = spark.table(table("bronze_merchants"))
print(f"bronze_events: {bronze.count()} rows (duplicates included)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate: quarantine bad records, continue with the rest

# COMMAND ----------

valid, quarantined = validate_events(bronze, merchants)
quarantined.write.mode("overwrite").saveAsTable(table("quarantine_events"))

n_quarantined = spark.table(table("quarantine_events")).count()
if n_quarantined:
    print(f"WARNING: {n_quarantined} events quarantined")
    display(spark.table(table("quarantine_events")).groupBy("quarantine_reason").count())
else:
    print("No events quarantined")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: dedup, then MERGE (idempotent)

# COMMAND ----------

merge_into_silver(spark, add_payout_date(dedup_events(valid)), table("silver_events"))
print(f"silver_events: {spark.table(table('silver_events')).count()} rows (one per event)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: expected payouts and reconciliation

# COMMAND ----------

expected = expected_payouts(spark.table(table("silver_events")), merchants)
expected.write.mode("overwrite").saveAsTable(table("gold_expected_payouts"))

recon = reconcile(spark, spark.table(table("gold_expected_payouts")), spark.table(table("bronze_settlement_reports")))
recon.write.mode("overwrite").saveAsTable(table("gold_reconciliation"))

for t in ["gold_expected_payouts", "gold_reconciliation"]:
    spark.sql(f"COMMENT ON TABLE {table(t)} IS 'Money columns are integer USD cents'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Results

# COMMAND ----------

display(spark.sql(f"""
    SELECT variance_reason, COUNT(*) AS merchant_days
    FROM {table('gold_reconciliation')}
    GROUP BY variance_reason
    ORDER BY variance_reason
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT payout_date, merchant_id, expected_net, reported_net, variance, variance_reason, mismatched_fields
    FROM {table('gold_reconciliation')}
    WHERE variance_reason <> 'matched'
    ORDER BY payout_date, merchant_id
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Row counts per layer
# MAGIC Run the notebook again: the counts stay the same (idempotent), and `DESCRIBE HISTORY` on
# MAGIC `silver_events` shows one more MERGE that inserted 0 rows.

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'bronze_events' AS layer, COUNT(*) AS rows FROM {table('bronze_events')}
    UNION ALL SELECT 'quarantine_events', COUNT(*) FROM {table('quarantine_events')}
    UNION ALL SELECT 'silver_events', COUNT(*) FROM {table('silver_events')}
    UNION ALL SELECT 'gold_expected_payouts', COUNT(*) FROM {table('gold_expected_payouts')}
    UNION ALL SELECT 'gold_reconciliation', COUNT(*) FROM {table('gold_reconciliation')}
"""))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {table('silver_events')}").select("version", "timestamp", "operation", "operationMetrics"))
