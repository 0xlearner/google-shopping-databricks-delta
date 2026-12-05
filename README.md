# Google Shopping → Delta Lake on Databricks, with parallel Apify actor runs

Land structured Google Shopping data (prices, discounts, merchants, brands, ratings) in **Delta tables** on
Databricks, using the Apify actor [`nextgensda/google-shopping-scraper`](https://apify.com/nextgensda/google-shopping-scraper).
Everything here runs on **Databricks Free Edition** (serverless), is deployed as a Databricks Asset Bundle, and
ends in an AI/BI dashboard you can query in plain English with Genie.

**Results from this repo, measured on real runs:**

| | |
|---|---|
| **Scale** | The same 6 actor runs (600 products) finish in **958 s one at a time → 259 s with 8 in parallel (3.7× faster)**, at the same cost. The scheduled job reaches **4.2×**. |
| **Reliability** | Every actor run is logged with status, timing, cost, and errors. Failed runs are retried, partial outages still deliver data, and re-loads never duplicate rows (`MERGE` on Apify run id). Bad rows are quarantined, not dropped. |
| **Cost** | **$1.14 per 1,000 products**, run start fees included (actor list price). A daily 600-product snapshot costs **$0.68/day (about $20/month)**. Databricks compute: about 5 serverless minutes per run. |

![Market pulse dashboard](docs/img/01-market-pulse.png)

---

## Why an actor instead of a scraping proxy API?

A common way to scrape from Databricks (for example [Scrape.do's walkthrough](https://scrape.do/blog/databricks-web-scraping/))
is to send each URL through a proxy API from a driver thread pool and store raw HTML. That works, but you still
have to parse the HTML, the driver does all the fetching, and scale is limited by your thread count.

With an Apify actor:

- **You get structured data, not HTML.** Each item already has `title`, `price_value`, `currency`, `price_was_value`,
  `merchant`, `brand`, `rating`, `position` and `shelves`. Bronze is usable on day one.
- **The scraping runs in Apify's cloud.** Databricks only *starts* runs and collects results, so the
  driver stays tiny. Parallelism is set by your Apify plan (for example 32 concurrent runs / 64 GB), not by driver threads.
- **You pay per result.** Running 8 searches in parallel costs the same as running them one after another, just faster.
- **Built-in guard-rails.** Each run has a hard cost cap (`max_total_charge_usd`), and the run's
  `chargedEventCounts` is logged for cost reporting.

## Architecture

```mermaid
flowchart LR
  subgraph Apify["Apify cloud"]
    A1["actor run<br/>us · headphones"]
    A2["actor run<br/>us · air fryer"]
    A3["... one run per<br/>query × country"]
  end
  subgraph DBX["Databricks (serverless, Free Edition)"]
    J["Job: for-each country<br/>(asyncio fan-out inside)"]
    B[("bronze_runs<br/>bronze_products (VARIANT)")]
    S[("silver_products<br/>+ quarantine")]
    G[("gold_* tables")]
    D["AI/BI dashboard<br/>+ Genie"]
  end
  J -- start / wait / fetch --> Apify
  Apify -- JSON items --> J
  J -- MERGE --> B --> S --> G --> D
```

| Layer | Table | What it holds |
|---|---|---|
| Bronze | `bronze_runs` | One row per actor run: status, attempts, error, timings, item count, charged events, cost, raw run JSON (`VARIANT`) |
| Bronze | `bronze_products` | Raw items exactly as the actor returned them, in a `VARIANT` column: new actor fields never break ingestion |
| Silver | `silver_products` | Typed, deduplicated: one row per product × country × query × day. `MERGE`d, liquid-clustered by `(country, snapshot_date)`, Change Data Feed on |
| Silver | `silver_products_quarantine` | Rows that failed data-quality rules (missing price or currency…), with the reason |
| Gold | `gold_category_price_index` | Median, min and max price, share on sale, average discount, rating, merchant and brand counts per market |
| Gold | `gold_merchant_share`, `gold_brand_share` | Share of shelf: who owns the Google Shopping results page |
| Gold | `gold_top_deals` | Deepest *plausible* discounts on products rated 4 or higher |
| Gold | `gold_price_anomalies` | Discounts above 70%: likely inflated "was" prices, flagged rather than shown as deals |
| Gold | `gold_price_changes` (view) | Day-over-day price moves; fills automatically as daily snapshots accumulate |
| Gold | `gold_pipeline_runs`, `gold_job_runs`, `gold_parallelism_benchmark` | Scale, reliability and cost KPIs |

## Repository layout

```
databricks.yml                      bundle: variables, dev target (profile "gshop")
resources/gshop_daily.job.yml       daily job (schedule shipped PAUSED)
resources/gshop.dashboard.yml       AI/BI dashboard
notebooks/00_connectivity_check.py  secret / Apify / PyPI / Delta checks
notebooks/01_ingest_bronze.py       parallel actor runs → bronze (MERGE)
notebooks/02_silver_gold.py         bronze → silver (quality rules) → gold
dashboards/build_dashboard.py       generates gshop.lvdash.json
genie/build_genie.py                Genie space definition (tables, instructions, sample questions)
```

---

## Step 1: Tools and workspace

You need:

- A **Databricks Free Edition** workspace (serverless only; that's fine for this project).
- The **Databricks CLI** (v0.281 or later for bundle dashboards), authenticated once:
  ```bash
  databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile gshop
  ```
- An **Apify account and API token** (Console → Settings → API & Integrations).

Free Edition notes:
- The catalog is `workspace`, not `main`.
- Outbound internet is limited to a set of trusted domains. `api.apify.com` and `pypi.org` are reachable, but
  run step 3 to confirm for your workspace.
- Free Edition is meant for non-commercial use. For production, run the same bundle on a paid workspace; no code changes are needed.

## Step 2: Store the Apify token as a secret, not in a widget

```bash
databricks secrets create-scope apify --profile gshop
databricks secrets put-secret apify token --profile gshop   # paste the token at the prompt
```

Notebooks read it with `dbutils.secrets.get("apify", "token")`. Databricks redacts the value if it's ever printed,
and it never appears in code, widgets, job parameters or git.

## Step 3: Connectivity check

`notebooks/00_connectivity_check.py` checks, without printing the token:

1. The secret can be read.
2. `api.apify.com` is reachable and the token is valid. It also prints your plan's `maxConcurrentActorJobs` and memory limit.
3. PyPI is reachable (for `%pip install apify-client`).
4. A Delta table can be written and read back in `workspace.gshop`.

## Step 4: Parallel ingestion into bronze

`notebooks/01_ingest_bronze.py` builds one actor run per *(query × country)* and fans them out with the async Apify client:

```python
async def run_one(client, sem, spec, max_attempts=2):
    async with sem:                                   # cap concurrency to your Apify plan
        for attempt in range(1, max_attempts + 1):
            run = await client.actor("nextgensda/google-shopping-scraper").start(
                run_input=build_input(spec), max_items=MAX_ITEMS,
                max_total_charge_usd=MAX_CHARGE,      # hard cost cap per run
                wait_for_resources=True)              # queue instead of failing when the plan is busy
            run = await client.run(run.id).wait_for_finish()
            if run.status == "SUCCEEDED":
                items = [i async for i in client.dataset(run.default_dataset_id).iterate_items(clean=True)]
                ...
```

Every run, whether it succeeded or failed, is written to `bronze_runs`, and its items go to `bronze_products` as `VARIANT`.
Both writes are `MERGE`s keyed on the Apify run id, so re-loading a run is always safe.

Parallelism happens at two levels:

1. **Inside a notebook:** one actor run per query, started concurrently (`asyncio.Semaphore(max_parallel)`).
2. **Across Databricks tasks:** the job's `for_each_task` runs one task per country (Free Edition allows 5 concurrent tasks).

## Step 5: Silver, gold, and data quality

`notebooks/02_silver_gold.py`:

- Casts the `VARIANT` payload into typed columns (`payload:price_value::double`, …).
- Sends rows with a missing price or currency to `silver_products_quarantine` with the reason. In our runs that's
  about 7% of listings, mostly "In stores nearby" tiles that have no price.
- `MERGE`s valid rows into `silver_products` (latest scrape of the day wins).
- Rebuilds the gold tables, including `gold_price_anomalies`. Listings claiming discounts above 70%
  (for example an air fryer at $68.68 that "was $6,386") are flagged and kept out of *Top deals*. About 1% of listings are flagged.

## Step 6: Schedule it

```bash
databricks bundle deploy
databricks bundle run gshop_daily     # one manual run
```

The job runs `ingest_by_country` (for-each us, gb, de) and then `silver_gold`. It is scheduled daily at 06:00 UTC but
ships **paused**. To enable it, use the toggle in the Jobs UI or set `pause_status: UNPAUSED` in
`resources/gshop_daily.job.yml`. Reliability settings:

- The ingest task fails only if **every** actor run failed. Partial failures are logged, and the data that did arrive is still delivered.
- Concurrent country tasks retry on Delta write conflicts.
- `silver_gold` retries automatically. It's idempotent, so a retry is always safe.

**What a daily schedule costs** (actor list price; 2 queries × 3 countries × 100 products):

| | Per run | Per month (30 runs) |
|---|---|---|
| Products (600 × $0.0008) | $0.48 | $14.40 |
| Run start fees (6 × $0.034) | $0.20 | $6.12 |
| **Total** | **$0.68** | **≈ $20.50** |
| Databricks | ≈ 5 min serverless | Free on Free Edition |

Need more depth? Product details cost an extra $6.00 per 1,000 products and price history an extra $8.00 per 1,000, both opt-in per run.
Larger runs spread the fixed per-run fee over more products: 200 products per search brings the listing cost to about $0.97 per 1,000.

## Step 7: Dashboard and Genie

`databricks bundle deploy` publishes the AI/BI dashboard:

- **Market pulse:** products, merchants, share of listings on sale, average discount, top merchants by share of shelf,
  top deals, and flagged implausible discounts.
- **Scale · reliability · cost:** run KPIs, the parallelism benchmark, scheduled job runs, and the full actor run log.

![Merchants and deals](docs/img/02-merchants-deals.png)
![Scale, reliability, cost](docs/img/03-scale-reliability-cost.png)

The dashboard's **Ask Genie** button opens a Genie space over the silver and gold tables (`genie/build_genie.py`), so
marketers can ask questions such as:

> *"Which merchant has the biggest share of wireless headphone listings in the UK?"*
> → Amazon.co.uk marketplace sellers, 26.7% of listings, then John Lewis (14.2%) and Amazon.co.uk (8.2%).

> *"Compare the share of air fryers on sale in the US, UK and Germany"*
> → US 50.7%, UK 30.1%, Germany 16.8%.

**Set up Genie in your own workspace.** Genie spaces aren't bundle resources, and their IDs are workspace-specific,
so you create the space once and then point the dashboard at it:

```bash
# 1. Create the Genie space (tables, instructions and sample questions come from genie/build_genie.py)
python3 genie/build_genie.py > /tmp/space.json
databricks genie create-space --json "$(python3 -c '
import json; print(json.dumps({
  "warehouse_id": "<your-sql-warehouse-id>",
  "title": "Google Shopping market pulse",
  "serialized_space": open("/tmp/space.json").read()}))')"

# 2. Rebuild the dashboard with its "Ask Genie" button pointing at your space, then deploy
GENIE_SPACE_ID=<space_id from step 1> python3 dashboards/build_dashboard.py
databricks bundle deploy
```

If `GENIE_SPACE_ID` isn't set, the dashboard is built without the Ask Genie button, and everything else works the same.

---

## Results

### What the data says (one day, 1,220 products, 328 merchants)

| Market | Listings on sale | Average discount when on sale | Largest merchant by share of shelf |
|---|---|---|---|
| US · wireless headphones | 50.7% | 38.2% | Best Buy (19.2%) |
| US · air fryer | 50.7% | 28.5% | Target (12.7%) |
| UK · wireless headphones | 40.1% | 26.5% | Amazon.co.uk marketplace (26.7%) |
| UK · air fryer | 30.1% | 24.9% | Amazon.co.uk (21.8%) |
| DE · wireless headphones | 15.7% | 23.7% | Amazon.de marketplace (34.6%) |
| DE · air fryer | 16.8% | 24.3% | Amazon.de marketplace (12.0%) |

US shoppers see three times as many discounted listings as German shoppers, and Amazon's marketplace owns a third of
the German headphone results.

### Scale: parallelism benchmark

Same workload each time: 6 actor runs × 100 products, `max_parallel` varied.

| Concurrent runs | Wall-clock | Products / min | Speedup | Cost |
|---|---|---|---|---|
| 1 | 958 s | 38 | 1.0× | $0.68 |
| 4 | 340 s | 106 | 2.8× | $0.68 |
| 8 | 259 s | 139 | **3.7×** | $0.68 |

The speedup levels off because the slowest single search (about 250 s) sets the minimum batch time. To go further, split
large searches into more, smaller runs: the Apify plan used here allows 32 concurrent runs.

### Reliability: what the run log shows

- 26 actor runs, 25 succeeded. The single failure was a deliberately mis-configured test run (cost cap below the $0.50
  minimum). It was rejected before it could start, logged with the error, and did not stop the batch.
- One run failed on its first attempt and **recovered automatically on retry**, with no manual action.
- Re-loading data is idempotent: every write is a `MERGE` keyed on the Apify run id or product key, so duplicates are impossible.

![Run log](docs/img/04-run-log.png)

---

## Gotchas we actually hit

1. **Apify rejects cost caps below $0.50 per run.** `max_total_charge_usd=0.20` fails with
   *"Maximum cost per run is less than the allowed minimum of $0.50"*. Use 0.50 or more.
2. **JSON `null` inside a `VARIANT` is not SQL `NULL`.** `payload:price_was_value IS NOT NULL` is true for
   `{"price_was_value": null}`. Always cast first: `payload:price_was_value::double IS NOT NULL`.
3. **Notebooks already have a running event loop**, so `asyncio.run()` fails there. Run the fan-out in a worker thread:
   `ThreadPoolExecutor(1).submit(asyncio.run, fan_out()).result()`.
4. **Serverless UDFs have no internet access.** All HTTP has to start from the driver (or from several job tasks), not from
   a Spark UDF. That's fine with an actor, because the heavy work runs in Apify's cloud anyway.
5. **Concurrent job tasks `MERGE` into the same tables.** Wrap the writes in a short retry on `Concurrent*` Delta conflicts.
6. **The catalog on Free Edition is `workspace`.** `main.default` fails with `SCHEMA_NOT_FOUND`.
7. **Some merchants inflate "was" prices.** A 98.9% discount is not a deal. Flag discounts above a plausibility
   threshold instead of featuring them.
8. **Prices come in local currencies.** Never sum or rank prices across USD, GBP and EUR. Compare percentages
   across countries instead. We told Genie this explicitly in its instructions.
9. **Bundle `mode: development`** prefixes resource names with `[dev <user>]` and pauses schedules. Add a `prod` target for clean names.

## Run order

```bash
databricks bundle validate
databricks bundle deploy                 # job + dashboard
databricks bundle run gshop_daily        # ingest → silver/gold
```

To try other categories or markets, change the `queries` and `countries` variables in `databricks.yml`
(country codes: us, gb, de, fr, ca, au, …).
