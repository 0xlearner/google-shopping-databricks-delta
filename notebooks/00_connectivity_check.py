# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Connectivity check
# MAGIC Free Edition serverless restricts outbound internet to a set of trusted domains.
# MAGIC This notebook verifies everything the pipeline depends on, without printing secrets:
# MAGIC 1. The Apify token can be read from the `apify` secret scope
# MAGIC 2. `api.apify.com` is reachable from the driver and the token is valid
# MAGIC 3. PyPI is reachable (for `%pip install apify-client`)
# MAGIC 4. The `workspace` catalog is writable (Delta round-trip)

# COMMAND ----------

import json
import requests

results = {}

def check(name, fn):
    try:
        results[name] = {"ok": True, "detail": fn()}
    except Exception as e:  # report, never raise: we want the full picture
        results[name] = {"ok": False, "detail": f"{type(e).__name__}: {str(e)[:300]}"}

# 1. Secret
def read_secret():
    tok = dbutils.secrets.get("apify", "token")
    return f"token present, length={len(tok)}"
check("secret_scope", read_secret)

# 2. Apify API (unauthenticated reachability, then authenticated identity)
def apify_reachable():
    r = requests.get("https://api.apify.com/v2/acts/nextgensda~google-shopping-scraper", timeout=20)
    return f"HTTP {r.status_code}"
check("apify_reachable", apify_reachable)

def apify_auth():
    tok = dbutils.secrets.get("apify", "token")
    r = requests.get("https://api.apify.com/v2/users/me/limits",
                     headers={"Authorization": f"Bearer {tok}"}, timeout=20)
    r.raise_for_status()
    d = r.json()["data"]
    return {
        "maxActorMemoryGbytes": d.get("limits", {}).get("maxActorMemoryGbytes"),
        "maxConcurrentActorJobs": d.get("limits", {}).get("maxConcurrentActorJobs"),
        "monthlyUsageUsd": d.get("current", {}).get("monthlyUsageUsd"),
        "maxMonthlyUsageUsd": d.get("limits", {}).get("maxMonthlyUsageUsd"),
    }
check("apify_auth", apify_auth)

# 3. PyPI
def pypi():
    r = requests.get("https://pypi.org/pypi/apify-client/json", timeout=20)
    return f"HTTP {r.status_code}, latest apify-client={r.json()['info']['version']}"
check("pypi", pypi)

# 4. Delta write in workspace catalog
def delta_roundtrip():
    spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gshop")
    spark.range(1).write.mode("overwrite").saveAsTable("workspace.gshop._connectivity_probe")
    n = spark.table("workspace.gshop._connectivity_probe").count()
    spark.sql("DROP TABLE workspace.gshop._connectivity_probe")
    return f"wrote+read {n} row"
check("delta_write", delta_roundtrip)

out = json.dumps(results, indent=2, default=str)
print(out)
dbutils.notebook.exit(out)
