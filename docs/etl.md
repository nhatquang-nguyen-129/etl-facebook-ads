# ETL for Facebook Ads

## Purpose

- **Extract** Facebook Ads data from `Facebook Ads API`

- **Transform** raw records into `normalized analytical schema`

- **Load** transformed data into `Google BigQuery` using idempotent `UPSERT` strategy

---

## Extract

- The extractor initializes Facebook Ads client using `FacebookSession` with `access_token`

- The extractor uses Facebook Marketing API endpoints `AdAccount`, `Campaign`, `AdSet`, `Ad`, `AdCreative`

- The extractor invokes `.api_get()` for metadata extraction and `.get_insights()` for performance extraction

- The extractor enforces insights extraction using `params = {"level": "campaign" | "ad"}`

- The extractor applies date filtering using `params = {"time_range": {"since": start_date, "until": end_date}}`

- The extractor transforms Facebook Ads API response objects into flattened `List[dict]` records

- The extractor converts extracted records into `pandas.DataFrame`

- The extractor propagates structured error metadata using `error.retryable` flag to support orchestration-level retry logic

- The extractor normalizes account identifiers by enforcing `act_{account_id}` prefix before API invocation

- The metadata extractor reads `name`, `currency` and `timezone_name` of the ad account in the same `AdAccount.api_get` call and writes them as `account_name`, `currency` and `time_zone`

- Insights dates follow the time zone of each ad account and are never converted; `time_zone` is stored so dates of accounts in different time zones are not summed or compared together

- The extractor marks HTTP 5xx, throttling codes `1`, `2`, `4`, `17`, `80000`, connection errors and malformed responses (e.g. HTML error pages) as `retryable=True`

- The extractor treats error code `190` (expired or invalid access token) and other API errors as `retryable=False`

- The extractor never prints the original exception and raises with `from None` because the SDK puts `access_token` in the request URL

- The metadata extractor keeps successfully extracted IDs and returns temporary failed IDs through `df.attrs["failed_*_ids"]` and `df.attrs["retryable"]`

- The metadata extractor defers remaining IDs to the next attempt on throttling or after 3 failed IDs, and skips IDs with permanent errors

---

## Transform

- The transformer converts `impressions`, `clicks`, `spend`, `result`, `messaging_conversations_started` and `purchase` to numeric with `pd.to_numeric(..., errors="coerce").fillna(0)`, then fixes their types: `spend` as `float64`, every count metric rounded to `int64`, so every monthly table has the same schema

- The transformer resolves `result` and `result_type` from `optimization_goal`: `REACH` and `IMPRESSIONS` use `impressions`, `THRUPLAY` uses `video_thruplay_watched_actions`, `CONVERSATIONS` uses `onsite_conversion.messaging_conversation_started_7d`

- The transformer falls back to lead actions then `unknown` with `result = 0` when no mapped action is found

- The transformer derives `messaging_conversations_started` and `purchase` from `actions`

- The transformer normalizes date into `UTC` timestamp and floors to daily granularity

- The transformer derives `year` dimension from normalized date

- The transformer derives `month` dimension using `YYYY-MM` format from normalized date

- The transformer enriches a constant platform column with value `Facebook`

- The transformer parses `campaign_name` using pipe `|` delimiter to derive structured dimensions

- The transformer parses `adset_name` using pipe `|` delimiter to derive structured dimensions

- The transformer fills missing parsed values with `unknown` to preserve schema consistency

---

## Load

- The loader uses `mode="upsert"` to support idempotent loading and deduplication

- The loader uses primary key(s) defined in `keys=[...]` to overwrite existing matching records

- The loader delegates execution to `InternalGoogleBigqueryLoader` for standardized BigQuery operations

- The loader uses `keys=["date"]` to deduplicate campaign and ad insights records at daily granularity

- The loader applies table partitioning on `partition={"field": "date"}` for campaign and ad insights

- The loader applies table clustering on `cluster=["campaign_id"]` for campaign insights and `cluster=["ad_id"]` for ad insights

- The loader uses composite primary keys `keys=["account_id", "campaign_id"]` for campaign metadata

- The loader uses composite primary keys `keys=["account_id", "adset_id"]` for adset metadata

- The loader uses composite primary keys `keys=["account_id", "ad_id"]` for ad metadata and ad creative

- The loader applies table clustering on `cluster=["campaign_id"]` for campaign metadata

- The loader applies table clustering on `cluster=["adset_id"]` for adset metadata

- The loader applies table clustering on `cluster=["ad_id"]` for ad metadata and ad creative

- The loader does not apply table partitioning for campaign, adset, ad metadata or ad creative

- ID columns are stored as `STRING` because the plugin forces columns ending with `_id` to `STRING` when creating tables