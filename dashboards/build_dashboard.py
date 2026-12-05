"""Generates gshop.lvdash.json (AI/BI dashboard) for the bundle. Run: python3 dashboards/build_dashboard.py

Queries use bare table names; catalog/schema come from the bundle's dataset_catalog/dataset_schema.
"""
import json
import os
from pathlib import Path

# Genie space to open from the dashboard's "Ask Genie" button (create it from genie/build_genie.py).
# Set GENIE_SPACE_ID to your own space id; leave it unset to build the dashboard without the button.
GENIE_SPACE_ID = os.environ.get("GENIE_SPACE_ID", "").strip()
PRICE_PRODUCT, PRICE_RUN_START = 0.0008, 0.034  # search-start $0.03 + actor-start 2 GB x $0.002

PCT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}
USD = {"type": "number-currency", "currencyCode": "USD", "decimalPlaces": {"type": "exact", "places": 2}}
INT = {"type": "number", "abbreviation": "compact", "decimalPlaces": {"type": "max", "places": 1}}


def lines(sql):
    return [l + "\n" for l in sql.strip().splitlines()]


def pos(x, y, w, h):
    return {"x": x, "y": y, "width": w, "height": h}


def text(name, md, p):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": md}}, "position": p}


def counter(name, ds, title, fname, expr, fmt=None, p=None, desc=None):
    value = {"fieldName": fname, "displayName": title}
    if fmt:
        value["format"] = fmt
    frame = {"showTitle": True, "title": title}
    if desc:
        frame.update(description=desc, showDescription=True)
    return {"widget": {"name": name,
        "queries": [{"name": "main_query", "query": {"datasetName": ds,
                     "fields": [{"name": fname, "expression": expr}], "disaggregated": False}}],
        "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": value}, "frame": frame}},
        "position": p}


def bar(name, ds, title, x, y, color=None, p=None, yfmt=None, desc=None, xsort=None):
    """x, y, color: (fieldName, expression, displayName)."""
    fields = [{"name": f[0], "expression": f[1]} for f in (x, y, color) if f]
    xenc = {"fieldName": x[0], "displayName": x[2], "scale": {"type": "categorical"}}
    if xsort:
        xenc["scale"]["sort"] = xsort
    yenc = {"fieldName": y[0], "displayName": y[2], "scale": {"type": "quantitative"}}
    if yfmt:
        yenc["format"] = yfmt
    enc = {"x": xenc, "y": yenc, "label": {"show": True}}
    spec = {"version": 3, "widgetType": "bar", "encodings": enc, "frame": {"showTitle": True, "title": title}}
    if color:
        enc["color"] = {"fieldName": color[0], "displayName": color[2], "scale": {"type": "categorical"}}
        spec["mark"] = {"layout": "group"}
    if desc:
        spec["frame"].update(description=desc, showDescription=True)
    return {"widget": {"name": name,
        "queries": [{"name": "main_query", "query": {"datasetName": ds, "fields": fields, "disaggregated": False}}],
        "spec": spec}, "position": p}


def table(name, ds, title, cols, p, desc=None):
    """cols: (fieldName, displayName, format|None)."""
    columns = []
    for f, d, fmt in cols:
        c = {"fieldName": f, "displayName": d}
        if fmt:
            c["format"] = fmt
        columns.append(c)
    frame = {"showTitle": True, "title": title}
    if desc:
        frame.update(description=desc, showDescription=True)
    return {"widget": {"name": name,
        "queries": [{"name": "main_query", "query": {"datasetName": ds,
                     "fields": [{"name": f, "expression": f"`{f}`"} for f, _, _ in cols], "disaggregated": True}}],
        "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": columns}, "frame": frame}},
        "position": p}


def multi_filter(name, title, field, datasets, p):
    return {"widget": {"name": name,
        "queries": [{"name": f"{name}_{d}", "query": {"datasetName": d,
                     "fields": [{"name": field, "expression": f"`{field}`"}], "disaggregated": False}} for d in datasets],
        "spec": {"version": 2, "widgetType": "filter-multi-select",
                 "encodings": {"fields": [{"fieldName": field, "displayName": title, "queryName": f"{name}_{d}"}
                                          for d in datasets]},
                 "frame": {"showTitle": True, "title": title}}},
        "position": p}


datasets = [
    {"name": "ds_products", "displayName": "Products (silver)", "queryLines": lines("""
SELECT concat(upper(country), ' · ', query) AS market, upper(country) AS country, query, snapshot_date,
       product_key, title, merchant, brand, price, currency,
       CASE WHEN on_sale THEN 1 ELSE 0 END AS on_sale_flag, discount_pct, rating
FROM silver_products
""")},
    {"name": "ds_merchants", "displayName": "Merchant share of shelf (gold)", "queryLines": lines("""
SELECT concat(upper(country), ' · ', query) AS market, upper(country) AS country, query, rank, merchant,
       products, share_of_shelf, top10_positions,
       coalesce(format_string('%.1f%%', avg_discount * 100), '–') AS avg_discount
FROM gold_merchant_share
WHERE snapshot_date = (SELECT max(snapshot_date) FROM gold_merchant_share) AND rank <= 5
ORDER BY market, rank, products DESC
""")},
    {"name": "ds_deals", "displayName": "Top deals (gold)", "queryLines": lines("""
SELECT concat(upper(country), ' · ', query) AS market, upper(country) AS country, query, deal_rank, title, merchant,
       format_string('%s %.2f', currency, price) AS price_now,
       format_string('%s %.2f', currency, price_was) AS price_before, discount_pct, rating
FROM gold_top_deals
WHERE snapshot_date = (SELECT max(snapshot_date) FROM gold_top_deals) AND deal_rank <= 5
ORDER BY discount_pct DESC
""")},
    {"name": "ds_anomalies", "displayName": "Suspicious discounts (gold)", "queryLines": lines("""
SELECT concat(upper(country), ' · ', query) AS market, upper(country) AS country, query, title, merchant,
       format_string('%s %.2f', currency, price) AS price_now,
       format_string('%s %.2f', currency, price_was) AS price_before, discount_pct, reason
FROM gold_price_anomalies
WHERE snapshot_date = (SELECT max(snapshot_date) FROM gold_price_anomalies)
ORDER BY discount_pct DESC
""")},
    {"name": "ds_runs", "displayName": "Actor runs (bronze log)", "queryLines": lines(f"""
SELECT apify_run_id, batch_id, coalesce(job_run_id, 'notebook') AS trigger, upper(country) AS country, query, status,
       CASE WHEN status = 'SUCCEEDED' THEN 1 ELSE 0 END AS success_flag, attempts, coalesce(error, '–') AS error, started_at,
       round(run_seconds) AS run_seconds, item_count, max_parallel,
       round(item_count * {PRICE_PRODUCT} + CASE WHEN status = 'SUCCEEDED' THEN {PRICE_RUN_START} ELSE 0 END, 4) AS list_cost_usd
FROM bronze_runs
ORDER BY started_at DESC NULLS LAST
""")},
    {"name": "ds_cost", "displayName": "Unit cost", "queryLines": lines(f"""
SELECT round(sum(item_count * {PRICE_PRODUCT} + CASE WHEN status = 'SUCCEEDED' THEN {PRICE_RUN_START} ELSE 0 END)
             * 1000 / sum(item_count), 2) AS cost_per_1k_products
FROM bronze_runs WHERE item_count >= 100
""")},
    {"name": "ds_bench", "displayName": "Parallelism benchmark (gold)", "queryLines": lines("""
SELECT concat(max_parallel, ' at a time') AS concurrency, max_parallel, wall_seconds, sequential_seconds,
       speedup_vs_serial, products_per_minute, list_price_cost_usd
FROM gold_parallelism_benchmark ORDER BY max_parallel
""")},
    {"name": "ds_jobs", "displayName": "Scheduled job runs (gold)", "queryLines": lines("""
SELECT job_run_id, job_started_at, actor_runs, succeeded, success_rate, products,
       actor_wall_seconds, sequential_seconds, parallel_speedup, list_price_cost_usd
FROM gold_job_runs ORDER BY job_started_at DESC
""")},
]

market_ds = ["ds_products", "ds_merchants", "ds_deals", "ds_anomalies"]
market_page = {"name": "market", "displayName": "Market pulse", "pageType": "PAGE_TYPE_CANVAS",
               "layoutVersion": "GRID_V1", "layout": [
    text("title", ["# Google Shopping market pulse\n", "\n",
                   "Live Google Shopping data from the Apify actor **nextgensda/google-shopping-scraper**, "
                   "landed in Delta tables on Databricks. Wireless headphones and air fryers across the US, UK and Germany."],
         pos(0, 0, 12, 2)),
    multi_filter("f_country", "Country", "country", market_ds, pos(0, 2, 6, 2)),
    multi_filter("f_query", "Category", "query", market_ds, pos(6, 2, 6, 2)),
    counter("k_products", "ds_products", "Products tracked", "count(product_key)", "COUNT(`product_key`)", INT, pos(0, 4, 3, 3)),
    counter("k_merchants", "ds_products", "Merchants", "countdistinct(merchant)", "COUNT(DISTINCT `merchant`)", INT, pos(3, 4, 3, 3)),
    counter("k_on_sale", "ds_products", "Listings on sale", "avg(on_sale_flag)", "AVG(`on_sale_flag`)", PCT, pos(6, 4, 3, 3)),
    counter("k_discount", "ds_products", "Avg discount (on-sale items)", "avg(discount_pct)", "AVG(`discount_pct`)", PCT, pos(9, 4, 3, 3)),
    bar("c_on_sale", "ds_products", "Share of listings on sale",
        ("country", "`country`", "Country"), ("avg(on_sale_flag)", "AVG(`on_sale_flag`)", "On sale"),
        ("query", "`query`", "Category"), pos(0, 7, 6, 5), PCT),
    bar("c_discount", "ds_products", "Average discount when on sale",
        ("country", "`country`", "Country"), ("avg(discount_pct)", "AVG(`discount_pct`)", "Avg discount"),
        ("query", "`query`", "Category"), pos(6, 7, 6, 5), PCT),
    table("t_merchants", "ds_merchants", "Top 5 merchants by share of shelf", [
        ("market", "Market", None), ("rank", "Rank", None), ("merchant", "Merchant", None),
        ("products", "Listings", None), ("share_of_shelf", "Share of shelf", PCT),
        ("top10_positions", "Top-10 positions", None), ("avg_discount", "Avg discount (on-sale items)", None)],
        pos(0, 12, 12, 7), "Latest snapshot. Share of shelf = merchant's listings / all listings in the market."),
    table("t_deals", "ds_deals", "Top deals (rating ≥ 4)", [
        ("market", "Market", None), ("title", "Product", None), ("merchant", "Merchant", None),
        ("price_now", "Price", None), ("price_before", "Was", None),
        ("discount_pct", "Discount", PCT), ("rating", "Rating", None)],
        pos(0, 19, 12, 7), "Five deepest discounts per market in the latest snapshot, excluding implausible (>70%) discounts."),
    table("t_anomalies", "ds_anomalies", "Flagged: implausible discounts (> 70%)", [
        ("market", "Market", None), ("title", "Product", None), ("merchant", "Merchant", None),
        ("price_now", "Price", None), ("price_before", "Claimed was-price", None),
        ("discount_pct", "Claimed discount", PCT)],
        pos(0, 26, 12, 6), "Data-quality rule: likely inflated reference prices. Kept out of 'Top deals', but not deleted."),
]}

pipeline_page = {"name": "pipeline", "displayName": "Scale · reliability · cost", "pageType": "PAGE_TYPE_CANVAS",
                 "layoutVersion": "GRID_V1", "layout": [
    text("p_title", ["# Pipeline: scale, reliability, cost\n", "\n",
                     "Each row is an Apify actor run tracked in `bronze_runs`. Runs execute in parallel in Apify's cloud; "
                     "Databricks only orchestrates and stores. Costs use the actor's public pay-per-event prices."],
         pos(0, 0, 12, 2)),
    counter("k_runs", "ds_runs", "Actor runs", "count(apify_run_id)", "COUNT(`apify_run_id`)", None, pos(0, 2, 3, 3)),
    counter("k_success", "ds_runs", "Run success rate", "avg(success_flag)", "AVG(`success_flag`)", PCT, pos(3, 2, 3, 3),
            "Failed runs are logged with the error, never silently dropped"),
    counter("k_items", "ds_runs", "Products landed", "sum(item_count)", "SUM(`item_count`)", INT, pos(6, 2, 3, 3)),
    {"widget": {"name": "k_cost", "queries": [{"name": "main_query", "query": {"datasetName": "ds_cost",
        "fields": [{"name": "cost_per_1k_products", "expression": "`cost_per_1k_products`"}], "disaggregated": True}}],
        "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {
            "fieldName": "cost_per_1k_products", "displayName": "Cost per 1,000 products", "format": USD,
            "formatTemplate": "${{@formatted}}"}},
            "frame": {"showTitle": True, "title": "Cost per 1,000 products",
                      "description": "Listing data incl. run start fees, list price", "showDescription": True}}},
     "position": pos(9, 2, 3, 3)},
    bar("c_bench_time", "ds_bench", "Same workload, more parallel runs: wall-clock seconds",
        ("concurrency", "`concurrency`", "Concurrent actor runs"), ("sum(wall_seconds)", "SUM(`wall_seconds`)", "Seconds"),
        None, pos(0, 5, 6, 5), None, "6 actor runs × 100 products each (600 products)",
        {"by": "custom-order", "orderedValues": ["1 at a time", "4 at a time", "8 at a time"]}),
    bar("c_bench_tput", "ds_bench", "Throughput: products per minute",
        ("concurrency", "`concurrency`", "Concurrent actor runs"), ("sum(products_per_minute)", "SUM(`products_per_minute`)", "Products / min"),
        None, pos(6, 5, 6, 5), None, "Same cost at every setting: you pay per product, not per minute",
        {"by": "custom-order", "orderedValues": ["1 at a time", "4 at a time", "8 at a time"]}),
    table("t_jobs", "ds_jobs", "Scheduled job runs", [
        ("job_started_at", "Started", None), ("actor_runs", "Actor runs", None), ("success_rate", "Success", PCT),
        ("products", "Products", None), ("actor_wall_seconds", "Wall seconds", None),
        ("sequential_seconds", "Sequential seconds", None), ("parallel_speedup", "Speed-up", None),
        ("list_price_cost_usd", "Cost (USD)", USD)], pos(0, 10, 12, 4),
        "Daily job: one Databricks task per country, actor runs per query in parallel inside each task"),
    table("t_runs", "ds_runs", "Actor run log", [
        ("started_at", "Started", None), ("trigger", "Job run", None), ("country", "Country", None),
        ("query", "Category", None), ("status", "Status", None), ("attempts", "Attempts", None),
        ("run_seconds", "Seconds", None), ("item_count", "Products", None),
        ("list_cost_usd", "Cost (USD)", USD), ("error", "Error", None)], pos(0, 14, 12, 7)),
]}

dashboard = {
    "datasets": datasets,
    "pages": [market_page, pipeline_page],
    "uiSettings": {"theme": {
        "canvasBackgroundColor": {"light": "#F7F8FA", "dark": "#1F272D"},
        "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "widgetBorderColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "fontColor": {"light": "#11171C", "dark": "#E8ECF0"},
        "selectionColor": {"light": "#2272B4", "dark": "#8ACAFF"},
        "visualizationColors": ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00"],
        "widgetHeaderAlignment": "LEFT", "widgetCornerRadius": 10}},
}
if GENIE_SPACE_ID:
    dashboard["uiSettings"]["genieSpace"] = {"isEnabled": True, "overrideId": GENIE_SPACE_ID, "enablementMode": "ENABLED"}

out = Path(__file__).with_name("gshop.lvdash.json")
out.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False))
print(f"wrote {out}")
