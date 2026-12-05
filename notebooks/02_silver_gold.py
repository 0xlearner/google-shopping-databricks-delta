# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze → Silver → Gold
# MAGIC
# MAGIC - **Silver** `silver_products`: one typed row per *product × country × query × day*.
# MAGIC   Upserted with `MERGE` (re-running the same day never duplicates), liquid-clustered by `(country, snapshot_date)`,
# MAGIC   Change Data Feed on (so "what changed since yesterday" is a query, not a project).
# MAGIC - **Data quality**: rows without a price/currency go to `silver_products_quarantine` with the reason — nothing is silently dropped.
# MAGIC - **Gold**: marketing-ready tables — category price index, merchant & brand share-of-shelf, top deals,
# MAGIC   day-over-day price moves, and pipeline KPIs (parallel speed-up, success rate, cost per 1,000 products).

# COMMAND ----------

dbutils.widgets.text("catalog_schema", "workspace.gshop", "Target catalog.schema")
T = dbutils.widgets.get("catalog_schema")

# Discounts above this are treated as suspicious "was" prices (inflated reference prices), not deals.
MAX_PLAUSIBLE_DISCOUNT = 0.70

# Public pay-per-event prices of nextgensda/google-shopping-scraper (USD), used for customer-equivalent cost.
PRICE_PRODUCT, PRICE_SEARCH_START, PRICE_ACTOR_START_PER_GB, RUN_MEMORY_GB = 0.0008, 0.03, 0.002, 2

# COMMAND ----------

# MAGIC %md ## Silver

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T}.silver_products (
  product_key STRING, country STRING, query STRING, snapshot_date DATE,
  title STRING, brand STRING, merchant STRING,
  price DOUBLE, price_was DOUBLE, currency STRING, discount_pct DOUBLE, on_sale BOOLEAN,
  rating DOUBLE, position INT, shelves ARRAY<STRING>, sponsored BOOLEAN, other_sellers BOOLEAN,
  image_url STRING, scraped_at TIMESTAMP, batch_id STRING, apify_run_id STRING, updated_at TIMESTAMP
)
CLUSTER BY (country, snapshot_date)
TBLPROPERTIES (delta.enableChangeDataFeed = true)
COMMENT 'Typed Google Shopping products, one row per product/country/query/day.'
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T}.silver_products_quarantine (
  apify_run_id STRING, item_index INT, country STRING, query STRING, reasons ARRAY<STRING>,
  payload VARIANT, quarantined_at TIMESTAMP
) COMMENT 'Bronze rows that failed data-quality rules, kept with the reason.'
""")

# Typed projection of bronze. Casting (::type) turns JSON nulls into SQL NULLs.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW typed AS
SELECT
  coalesce(payload:pid::string, payload:cid::string, payload:gid::string, sha2(payload:title::string, 256)) AS product_key,
  country, query,
  to_date(coalesce(payload:scrapedAt::timestamp, ingested_at)) AS snapshot_date,
  payload:title::string AS title,
  payload:brand::string AS brand,
  payload:merchant::string AS merchant,
  payload:price_value::double AS price,
  payload:price_was_value::double AS price_was,
  payload:currency::string AS currency,
  payload:rating::double AS rating,
  payload:position::int AS position,
  cast(payload:shelves AS ARRAY<STRING>) AS shelves,
  payload:sponsored::boolean AS sponsored,
  payload:other_sellers::boolean AS other_sellers,
  payload:image::string AS image_url,
  coalesce(payload:scrapedAt::timestamp, ingested_at) AS scraped_at,
  batch_id, apify_run_id, item_index, payload,
  filter(array(
    CASE WHEN payload:price_value::double IS NULL THEN 'missing_price' END,
    CASE WHEN payload:currency::string IS NULL THEN 'missing_currency' END,
    CASE WHEN payload:title::string IS NULL THEN 'missing_title' END,
    CASE WHEN payload:price_value::double <= 0 THEN 'non_positive_price' END
  ), x -> x IS NOT NULL) AS dq_reasons
FROM {T}.bronze_products
WHERE payload:dataType::string = 'product'
""")

# Quarantine (idempotent on run + item)
spark.sql(f"""
MERGE INTO {T}.silver_products_quarantine t
USING (SELECT apify_run_id, item_index, country, query, dq_reasons AS reasons, payload, current_timestamp() AS quarantined_at
       FROM typed WHERE size(dq_reasons) > 0) s
ON t.apify_run_id = s.apify_run_id AND t.item_index = s.item_index
WHEN NOT MATCHED THEN INSERT *
""")

# Upsert valid rows; latest scrape of the day wins.
spark.sql(f"""
MERGE INTO {T}.silver_products t
USING (
  SELECT product_key, country, query, snapshot_date, title, brand, merchant, price, price_was, currency,
         CASE WHEN price_was > price THEN round(1 - price / price_was, 4) END AS discount_pct,
         coalesce(price_was > price, false) AS on_sale,
         rating, position, shelves, sponsored, other_sellers, image_url, scraped_at, batch_id, apify_run_id,
         current_timestamp() AS updated_at
  FROM typed WHERE size(dq_reasons) = 0
  QUALIFY row_number() OVER (PARTITION BY product_key, country, query, snapshot_date ORDER BY scraped_at DESC, item_index) = 1
) s
ON  t.product_key = s.product_key AND t.country = s.country AND t.query = s.query AND t.snapshot_date = s.snapshot_date
WHEN MATCHED AND s.scraped_at >= t.scraped_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# MAGIC %md ## Gold

# COMMAND ----------

gold = {
"gold_category_price_index": f"""
SELECT snapshot_date, country, query, any_value(currency) AS currency,
       count(*) AS products,
       round(percentile_approx(price, 0.5), 2) AS median_price,
       round(min(price), 2) AS min_price, round(max(price), 2) AS max_price,
       round(avg(CASE WHEN on_sale THEN 1 ELSE 0 END), 3) AS share_on_sale,
       round(avg(discount_pct), 3) AS avg_discount_when_on_sale,
       round(avg(rating), 2) AS avg_rating,
       count(DISTINCT merchant) AS merchants, count(DISTINCT brand) AS brands
FROM {T}.silver_products GROUP BY ALL""",

"gold_merchant_share": f"""
SELECT snapshot_date, country, query, merchant,
       count(*) AS products,
       round(count(*) / sum(count(*)) OVER (PARTITION BY snapshot_date, country, query), 4) AS share_of_shelf,
       count_if(position <= 10) AS top10_positions,
       round(avg(price), 2) AS avg_price, round(avg(discount_pct), 3) AS avg_discount,
       rank() OVER (PARTITION BY snapshot_date, country, query ORDER BY count(*) DESC) AS rank
FROM {T}.silver_products GROUP BY ALL""",

"gold_brand_share": f"""
SELECT snapshot_date, country, query, coalesce(brand, '(unbranded)') AS brand,
       count(*) AS products,
       round(count(*) / sum(count(*)) OVER (PARTITION BY snapshot_date, country, query), 4) AS share_of_shelf,
       round(percentile_approx(price, 0.5), 2) AS median_price, round(avg(rating), 2) AS avg_rating,
       rank() OVER (PARTITION BY snapshot_date, country, query ORDER BY count(*) DESC) AS rank
FROM {T}.silver_products GROUP BY ALL""",

"gold_top_deals": f"""
SELECT snapshot_date, country, query, title, brand, merchant, currency, price, price_was,
       discount_pct, rating, image_url,
       row_number() OVER (PARTITION BY snapshot_date, country, query ORDER BY discount_pct DESC, rating DESC) AS deal_rank
FROM {T}.silver_products
WHERE on_sale AND coalesce(rating, 0) >= 4 AND discount_pct <= {MAX_PLAUSIBLE_DISCOUNT}
QUALIFY deal_rank <= 20""",

"gold_price_anomalies": f"""
SELECT snapshot_date, country, query, title, brand, merchant, currency, price, price_was, discount_pct,
       'discount above {int(MAX_PLAUSIBLE_DISCOUNT * 100)}%: likely inflated reference price' AS reason
FROM {T}.silver_products
WHERE discount_pct > {MAX_PLAUSIBLE_DISCOUNT}""",

"gold_pipeline_runs": f"""
SELECT batch_id, any_value(job_run_id) AS job_run_id,
       min(started_at) AS batch_started_at,
       any_value(max_parallel) AS max_parallel,
       count(*) AS actor_runs,
       count_if(status = 'SUCCEEDED') AS succeeded,
       round(count_if(status = 'SUCCEEDED') / count(*), 3) AS success_rate,
       sum(attempts - 1) AS retries,
       sum(item_count) AS products,
       any_value(batch_seconds) AS wall_seconds,
       round(sum(run_seconds), 1) AS sequential_seconds,
       round(sum(run_seconds) / nullif(any_value(batch_seconds), 0), 2) AS parallel_speedup,
       round(sum(item_count) * {PRICE_PRODUCT}
             + count_if(status = 'SUCCEEDED') * ({PRICE_SEARCH_START} + {PRICE_ACTOR_START_PER_GB} * {RUN_MEMORY_GB}), 4) AS list_price_cost_usd,
       round(1000 * (sum(item_count) * {PRICE_PRODUCT}
             + count_if(status = 'SUCCEEDED') * ({PRICE_SEARCH_START} + {PRICE_ACTOR_START_PER_GB} * {RUN_MEMORY_GB}))
             / nullif(sum(item_count), 0), 3) AS cost_per_1k_products_usd,
       round(sum(event_cost_usd), 4) AS actual_charged_usd,
       round(sum(platform_usage_usd), 4) AS apify_platform_usage_usd
FROM {T}.bronze_runs GROUP BY batch_id""",
}
for name, q in gold.items():
    spark.sql(f"CREATE OR REPLACE TABLE {T}.{name} AS {q}")

# Scheduled-job view of the pipeline: one row per job run (all country tasks together).
spark.sql(f"""
CREATE OR REPLACE TABLE {T}.gold_job_runs AS
SELECT job_run_id,
       min(started_at) AS job_started_at,
       count(*) AS actor_runs, count_if(status = 'SUCCEEDED') AS succeeded,
       round(count_if(status = 'SUCCEEDED') / count(*), 3) AS success_rate,
       sum(item_count) AS products,
       round((unix_timestamp(max(finished_at)) - unix_timestamp(min(started_at))), 1) AS actor_wall_seconds,
       round(sum(run_seconds), 1) AS sequential_seconds,
       round(sum(run_seconds) / nullif(unix_timestamp(max(finished_at)) - unix_timestamp(min(started_at)), 0), 2) AS parallel_speedup,
       round(sum(item_count) * {PRICE_PRODUCT}
             + count_if(status = 'SUCCEEDED') * ({PRICE_SEARCH_START} + {PRICE_ACTOR_START_PER_GB} * {RUN_MEMORY_GB}), 4) AS list_price_cost_usd
FROM {T}.bronze_runs WHERE job_run_id IS NOT NULL GROUP BY job_run_id
""")

# Parallelism benchmark: identical workloads (same number of actor runs, same items per run)
# executed from a single notebook with different max_parallel settings.
spark.sql(f"""
CREATE OR REPLACE TABLE {T}.gold_parallelism_benchmark AS
WITH b AS (
  SELECT * FROM {T}.gold_pipeline_runs
  WHERE job_run_id IS NULL AND succeeded = 6 AND products = 600
  QUALIFY row_number() OVER (PARTITION BY max_parallel ORDER BY batch_started_at DESC) = 1
)
SELECT max_parallel, actor_runs, products, wall_seconds, sequential_seconds, parallel_speedup,
       round(products / wall_seconds * 60, 1) AS products_per_minute,
       round(first_value(wall_seconds) OVER (ORDER BY max_parallel) / wall_seconds, 2) AS speedup_vs_serial,
       list_price_cost_usd, batch_id
FROM b ORDER BY max_parallel
""")

# Day-over-day price moves: a view, so it fills in automatically as daily snapshots accumulate.
spark.sql(f"""
CREATE OR REPLACE VIEW {T}.gold_price_changes AS
WITH x AS (
  SELECT *, lag(price) OVER w AS prev_price, lag(snapshot_date) OVER w AS prev_date
  FROM {T}.silver_products
  WINDOW w AS (PARTITION BY product_key, country, query ORDER BY snapshot_date)
)
SELECT snapshot_date, prev_date, country, query, product_key, title, brand, merchant, currency,
       prev_price, price, round(price - prev_price, 2) AS change, round(price / prev_price - 1, 4) AS change_pct
FROM x WHERE prev_price IS NOT NULL AND price <> prev_price
""")

# COMMAND ----------

import json
counts = {t: spark.table(f"{T}.{t}").count() for t in
          ["bronze_products", "silver_products", "silver_products_quarantine", *gold.keys(),
           "gold_job_runs", "gold_parallelism_benchmark", "gold_price_changes"]}
print(json.dumps(counts, indent=2))
dbutils.notebook.exit(json.dumps(counts))
