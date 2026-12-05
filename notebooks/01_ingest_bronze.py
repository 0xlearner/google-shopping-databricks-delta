# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingest Google Shopping → Bronze (parallel Apify actor runs)
# MAGIC
# MAGIC **What this does**
# MAGIC - Fans out one Apify actor run per *(query × country)* — all running **concurrently in Apify's cloud**.
# MAGIC   The Databricks driver only orchestrates (start → wait → fetch), so it stays tiny and cheap.
# MAGIC - Concurrency is capped with an `asyncio.Semaphore` (`max_parallel`) to respect the Apify plan's memory limit.
# MAGIC - Every run has a hard **cost cap** (`max_total_charge_usd`) and is **retried** once on failure.
# MAGIC - Lands raw JSON as a Delta `VARIANT` column (schema-on-read: new actor fields never break ingestion)
# MAGIC   and a run log with status, duration and cost — keyed by `apify_run_id`, so re-loads are **idempotent** (MERGE).
# MAGIC
# MAGIC **Token**: read from the Databricks secret scope `apify` / key `token` — never in code, widgets or output.

# COMMAND ----------

# MAGIC %pip install -q apify-client==3.6.0
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("queries", "wireless headphones,air fryer", "Queries (comma-separated)")
dbutils.widgets.text("countries", "us,gb,de", "Countries (comma-separated)")
dbutils.widgets.text("max_items", "100", "Max products per search")
dbutils.widgets.text("max_parallel", "8", "Max concurrent actor runs")
dbutils.widgets.dropdown("include_details", "false", ["false", "true"], "Include product details")
dbutils.widgets.text("max_charge_usd", "1.00", "Cost cap per run (USD)")
dbutils.widgets.text("catalog_schema", "workspace.gshop", "Target catalog.schema")
dbutils.widgets.text("job_run_id", "", "Job run id (set by the scheduled job)")

# COMMAND ----------

import asyncio, json, time, uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal

from apify_client import ApifyClientAsync

ACTOR_ID = "nextgensda/google-shopping-scraper"
LANG = {"us": "en", "gb": "en", "de": "de", "fr": "fr", "ca": "en", "au": "en"}

w = dbutils.widgets.get
QUERIES = [q.strip() for q in w("queries").split(",") if q.strip()]
COUNTRIES = [c.strip().lower() for c in w("countries").split(",") if c.strip()]
MAX_ITEMS = int(w("max_items"))
MAX_PARALLEL = int(w("max_parallel"))
INCLUDE_DETAILS = w("include_details") == "true"
MAX_CHARGE = Decimal(w("max_charge_usd"))
TARGET = w("catalog_schema")
JOB_RUN_ID = w("job_run_id") or None

BATCH_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
specs = [{"query": q, "country": c} for c in COUNTRIES for q in QUERIES]
print(f"batch {BATCH_ID}: {len(specs)} actor runs, max {MAX_PARALLEL} in parallel")

# COMMAND ----------

def build_input(spec):
    return {
        "queries": [spec["query"]],
        "country": spec["country"],
        "language": LANG.get(spec["country"], "en"),
        "maxProductsPerSearch": MAX_ITEMS,
        "maxItems": MAX_ITEMS,
        "includeDetails": INCLUDE_DETAILS,
        "maxStores": 0,
        "includePriceHistory": False,
        "maxReviews": 0,
        "proxyConfiguration": {"useApifyProxy": True, "apifyProxyGroups": ["RESIDENTIAL"]},
    }


async def run_one(client, sem, spec, max_attempts=2):
    """Start one actor run, wait for it, fetch its dataset. Never raises: failures are recorded."""
    rec = {**spec, "batch_id": BATCH_ID, "attempts": 0, "error": None, "items": [], "run": None, "ok": False}
    async with sem:
        for attempt in range(1, max_attempts + 1):
            rec["attempts"] = attempt
            t0 = time.monotonic()
            try:
                run = await client.actor(ACTOR_ID).start(
                    run_input=build_input(spec),
                    max_items=MAX_ITEMS,
                    max_total_charge_usd=MAX_CHARGE,
                    wait_for_resources=True,  # queue instead of failing if plan memory is momentarily full
                )
                run = await client.run(run.id).wait_for_finish()
                rec["wall_seconds"] = round(time.monotonic() - t0, 1)
                rec["run"] = run
                if run.status != "SUCCEEDED":
                    rec["error"] = f"run {run.id} ended {run.status}: {run.status_message}"
                    continue  # retry
                rec["items"] = [i async for i in client.dataset(run.default_dataset_id).iterate_items(clean=True)]
                # Keep the reason for any earlier failed attempt: it explains the retry in the run log.
                rec["error"] = f"recovered after retry: {rec['error']}" if rec["error"] else None
                rec["ok"] = True
                break
            except Exception as e:
                rec["wall_seconds"] = round(time.monotonic() - t0, 1)
                rec["error"] = f"{type(e).__name__}: {str(e)[:300]}"
                await asyncio.sleep(5 * attempt)
    print(f"  {spec['country']}/{spec['query']}: {len(rec['items'])} items, "
          f"{rec.get('wall_seconds')}s, attempts={rec['attempts']}, error={rec['error']}")
    return rec


async def fan_out():
    client = ApifyClientAsync(dbutils.secrets.get("apify", "token"), max_retries=4)
    sem = asyncio.Semaphore(MAX_PARALLEL)
    return await asyncio.gather(*(run_one(client, sem, s) for s in specs))


t_batch = time.monotonic()
# Notebook kernels already own an event loop, so run ours in a worker thread.
with ThreadPoolExecutor(1) as ex:
    results = ex.submit(asyncio.run, fan_out()).result()
BATCH_SECONDS = round(time.monotonic() - t_batch, 1)
print(f"batch wall time: {BATCH_SECONDS}s")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TARGET}")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}.bronze_runs (
  batch_id STRING, apify_run_id STRING, query STRING, country STRING,
  status STRING, attempts INT, error STRING,
  started_at TIMESTAMP, finished_at TIMESTAMP, run_seconds DOUBLE, wall_seconds DOUBLE,
  item_count INT, max_parallel INT, batch_seconds DOUBLE, include_details BOOLEAN,
  platform_usage_usd DOUBLE, charged_event_counts MAP<STRING, BIGINT>, event_cost_usd DOUBLE,
  console_url STRING, run_json VARIANT, ingested_at TIMESTAMP, job_run_id STRING
) COMMENT 'One row per Apify actor run: status, timing, cost. Source of truth for reliability & cost reporting.'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}.bronze_products (
  batch_id STRING, apify_run_id STRING, query STRING, country STRING,
  item_index INT, payload VARIANT, ingested_at TIMESTAMP
) COMMENT 'Raw Google Shopping items exactly as returned by the actor (schema-on-read).'
""")

# COMMAND ----------

def event_prices(run_dict):
    """Per-event USD prices from the run's pricing info (pay-per-event actors)."""
    try:
        evs = run_dict["pricingInfo"]["pricingPerEvent"]["actorChargeEvents"]
        return {k: float(v["eventPriceUsd"]) for k, v in evs.items()}
    except (KeyError, TypeError):
        return {}

now = datetime.now(timezone.utc)
run_rows, item_rows = [], []
for r in results:
    run = r["run"]
    rd = run.model_dump(mode="json", by_alias=True, exclude_none=True) if run else {}
    counts = {k: int(v) for k, v in (rd.get("chargedEventCounts") or {}).items()}
    prices = event_prices(rd)
    started = run.started_at if run else None
    finished = run.finished_at if run else None
    run_rows.append((
        BATCH_ID, rd.get("id") or f"failed-{uuid.uuid4().hex[:8]}", r["query"], r["country"],
        rd.get("status", "NOT_STARTED"), r["attempts"], r["error"],
        started, finished,
        (finished - started).total_seconds() if started and finished else None, r.get("wall_seconds"),
        len(r["items"]), MAX_PARALLEL, BATCH_SECONDS, INCLUDE_DETAILS,
        rd.get("usageTotalUsd"), counts,
        round(sum(prices.get(k, 0.0) * n for k, n in counts.items()), 4) if prices else None,
        rd.get("consoleUrl"), json.dumps(rd), now, JOB_RUN_ID,
    ))
    for idx, item in enumerate(r["items"]):
        item_rows.append((BATCH_ID, rd["id"], r["query"], r["country"], idx, json.dumps(item), now))

runs_df = spark.createDataFrame(run_rows, """
  batch_id STRING, apify_run_id STRING, query STRING, country STRING, status STRING, attempts INT, error STRING,
  started_at TIMESTAMP, finished_at TIMESTAMP, run_seconds DOUBLE, wall_seconds DOUBLE, item_count INT,
  max_parallel INT, batch_seconds DOUBLE, include_details BOOLEAN, platform_usage_usd DOUBLE,
  charged_event_counts MAP<STRING, BIGINT>, event_cost_usd DOUBLE, console_url STRING, run_json STRING,
  ingested_at TIMESTAMP, job_run_id STRING""").selectExpr(
    "* EXCEPT (run_json, ingested_at, job_run_id)", "parse_json(run_json) AS run_json", "ingested_at", "job_run_id")

items_df = spark.createDataFrame(item_rows, """
  batch_id STRING, apify_run_id STRING, query STRING, country STRING, item_index INT,
  payload STRING, ingested_at TIMESTAMP""").selectExpr("* EXCEPT (payload, ingested_at)",
                                                       "parse_json(payload) AS payload", "ingested_at")

# Idempotent upserts keyed by Apify run id (+ item position): re-loading a run never duplicates rows.
runs_df.createOrReplaceTempView("new_runs")
items_df.createOrReplaceTempView("new_items")

def merge_with_retry(sql, attempts=6):
    """Parallel job tasks (one per country) MERGE into the same tables; retry Delta write conflicts."""
    for i in range(attempts):
        try:
            return spark.sql(sql)
        except Exception as e:
            if "Concurrent" not in type(e).__name__ + str(e) or i == attempts - 1:
                raise
            time.sleep(3 * (i + 1))

merge_with_retry(f"""MERGE INTO {TARGET}.bronze_runs t USING new_runs s ON t.apify_run_id = s.apify_run_id
              WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
merge_with_retry(f"""MERGE INTO {TARGET}.bronze_products t USING new_items s
              ON t.apify_run_id = s.apify_run_id AND t.item_index = s.item_index
              WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

summary = {
    "batch_id": BATCH_ID,
    "runs": len(results),
    "succeeded": sum(1 for r in results if r["ok"]),
    "items": len(item_rows),
    "batch_seconds": BATCH_SECONDS,
    "sum_run_seconds": round(sum((row[9] or 0) for row in run_rows), 1),
    "event_cost_usd": round(sum((row[17] or 0) for row in run_rows), 4),
    "errors": [r["error"] for r in results if not r["ok"]],
    "recovered": [r["error"] for r in results if r["ok"] and r["error"]],
}
print(json.dumps(summary, indent=2))
# Failures are already logged in bronze_runs; fail the task only if nothing succeeded,
# so a partial outage still delivers data while a total outage alerts the job owner.
if summary["succeeded"] == 0:
    raise RuntimeError(f"All {summary['runs']} actor runs failed: {summary['errors'][:3]}")
dbutils.notebook.exit(json.dumps(summary))
