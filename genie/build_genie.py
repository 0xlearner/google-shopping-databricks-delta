"""Builds the serialized Genie space for the Google Shopping demo. Prints JSON to stdout.

Create:  python3 genie/build_genie.py > /tmp/space.json, then `databricks genie create-space` (see README).
"""
import json
import uuid

S = "workspace.gshop"


def newid():
    return uuid.uuid4().hex


tables = [
    {"identifier": f"{S}.gold_brand_share"},
    {"identifier": f"{S}.gold_category_price_index"},
    {"identifier": f"{S}.gold_merchant_share"},
    {"identifier": f"{S}.gold_top_deals"},
    {"identifier": f"{S}.silver_products", "column_configs": sorted([
        {"column_name": "country", "description": ["Lowercase ISO code: us, gb (United Kingdom), de (Germany)."],
         "synonyms": ["market", "region"], "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "query", "description": ["Google Shopping search the product came from (product category)."],
         "synonyms": ["category", "search term"], "enable_format_assistance": True, "enable_entity_matching": True},
        {"column_name": "merchant", "synonyms": ["store", "retailer", "seller"]},
        {"column_name": "price", "description": ["Current price in the local currency given by `currency`."]},
        {"column_name": "price_was", "description": ["Previous / strike-through price; NULL when not on sale."]},
        {"column_name": "discount_pct", "description": ["1 - price / price_was, as a 0-1 fraction."], "synonyms": ["discount", "markdown"]},
        {"column_name": "product_key", "description": ["Google Shopping product id."]},
        {"column_name": "image_url", "exclude": True},
        {"column_name": "apify_run_id", "exclude": True},
        {"column_name": "batch_id", "exclude": True},
    ], key=lambda c: c["column_name"])},
]

rules = [
    "Data: Google Shopping listings scraped daily by the Apify actor nextgensda/google-shopping-scraper. "
    "Markets are country (us, gb, de) x query ('wireless headphones', 'air fryer').",
    "Countries are stored lowercase: 'us' = United States, 'gb' = United Kingdom/UK/Britain, 'de' = Germany.",
    "Prices are in local currency (USD, GBP, EUR). Never sum or average prices across countries; compare within a country, "
    "or compare percentages (discounts, share on sale) across countries. When listing prices from different countries, "
    "show each with its currency and do NOT say which country is cheaper or more expensive (no exchange rates are available).",
    "Unless the user asks for history, use the latest snapshot_date only.",
    "'On sale' means on_sale = true (price below price_was). Discounts are 0-1 fractions; show them as percentages.",
    "Share of shelf = a merchant's or brand's listings divided by all listings in that country and query "
    "(gold_merchant_share.share_of_shelf, gold_brand_share.share_of_shelf).",
    "For 'best deals', prefer gold_top_deals (on sale, rating >= 4, ranked by discount).",
]

samples = [
    "Which merchant has the biggest share of wireless headphone listings in the UK?",
    "Compare the share of air fryers on sale in the US, UK and Germany",
    "Show the 5 deepest discounts on headphones rated 4+ in Germany",
    "Which brands dominate air fryer listings in the US?",
    "What is the median price of wireless headphones in each country?",
]

examples = [
    ("Which merchant has the biggest share of wireless headphone listings in the UK?",
     f"SELECT merchant, products, share_of_shelf FROM {S}.gold_merchant_share "
     f"WHERE country = 'gb' AND query = 'wireless headphones' "
     f"AND snapshot_date = (SELECT max(snapshot_date) FROM {S}.gold_merchant_share) ORDER BY products DESC LIMIT 5"),
    ("Compare the share of air fryers on sale across countries",
     f"SELECT country, currency, products, share_on_sale, avg_discount_when_on_sale FROM {S}.gold_category_price_index "
     f"WHERE query = 'air fryer' AND snapshot_date = (SELECT max(snapshot_date) FROM {S}.gold_category_price_index) "
     f"ORDER BY share_on_sale DESC"),
]

space = {
    "version": 2,
    "config": {"sample_questions": sorted([{"id": newid(), "question": [q]} for q in samples], key=lambda x: x["id"])},
    "data_sources": {"tables": sorted(tables, key=lambda t: t["identifier"])},
    "instructions": {
        "text_instructions": [{"id": newid(), "content": rules}],
        "example_question_sqls": sorted([{"id": newid(), "question": [q], "sql": [s]} for q, s in examples],
                                        key=lambda x: x["id"]),
    },
}
print(json.dumps(space))
