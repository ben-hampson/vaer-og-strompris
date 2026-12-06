# Weather and electricity prices – Stavanger (NO2)
 
A Databricks pipeline that ingests hourly weather and day-ahead electricity prices for Stavanger, joins them per hour and analyses how temperature relates to price. Medallion architecture on Delta tables in Unity Catalog, with data quality checks and idempotent tasks.
 
## Data sources
 
- **MET Frost API** – Stavanger lufthavn Sola (`SN44560`): temperature, precipitation, wind speed, air pressure. OAuth2 client credentials.
- **hvakosterstrommen.no** – spot prices for `NO2` (excl. VAT and grid fees). 15-minute prices (since 2025-10-01) are averaged to hourly.
 
## Architecture
 
```
weather_price
├── bronze      raw API responses as JSON strings + request metadata
│   ├── raw_weather              station × month
│   └── raw_prices               price area × day
├── silver      parsed, typed, hourly, UTC
│   ├── weather_hourly           temp_c, precip_mm, wind_ms, pressure_hpa
│   ├── prices_hourly            nok_per_kwh, n_intervals, is_complete
│   └── weather_price_hourly     hourly spine + join + gap handling + flags
├── gold        rebuilt in full every run
│   ├── price_by_temp_bucket     price stats per 2 °C interval and season
│   ├── daily_weather_price      daily means, rolling precipitation, degree days
│   └── temp_price_correlation   correlations per season
└── ops         append-only pipeline metadata
    ├── ingestion_log            one row per API call
    ├── task_runs                start/end per notebook run
    ├── dq_results               one row per check
    └── silver_rejects           rows that failed validation
```
 
**Missing values** in `weather_price_hourly`: temperature, wind and pressure are linearly interpolated for gaps of up to 3 hours and flagged `is_<col>_imputed`; longer gaps stay null. Precipitation and price are never imputed. `has_price` / `has_weather` mark usable hours.
 
## How to run
 
1. Store the Frost credentials:
```bash
databricks secrets create-scope frost
databricks secrets put-secret frost frost_client_id
databricks secrets put-secret frost frost_secret
```
2. Run `00_setup` to create the catalog, schemas and ops tables.
3. Create one job with the notebooks in order. `01` and `02` run in parallel. `03` depends on `02` and `04` on `01`. Then `05`, `06`, and finally a dashboard refresh:
 
   | Notebook | Writes |
   |---|---|
   | `01_bronze_frost_weather` | `bronze.raw_weather` |
   | `02_bronze_prices` | `bronze.raw_prices` |
   | `03_silver_prices_hourly` | `silver.prices_hourly` |
   | `04_silver_weather_hourly` | `silver.weather_hourly` |
   | `05_silver_weather_price_hourly` | `silver.weather_price_hourly` |
   | `06_gold_aggregates` | `gold.*` |
 
4. Pass `start_date`, `end_date` and `run_id = {{job.run_id}}` to every task. Schedule daily after 14:00 Europe/Oslo, when next-day prices are published.
 
Re-running any date range is safe: bronze uses `MERGE`, silver uses `MERGE` or `replaceWhere`, and gold is rebuilt.
 
## Error handling and data quality
 
- Retries with backoff on timeouts, 429 and 5xx; no retry on 400/403; 404/412 logged as `skipped`.
- A failing chunk never stops the others. The task fails at the end, after logging.
- Unparseable rows go to `ops.silver_rejects`.
- Critical DQ checks fail the task: unique keys, full hourly coverage, required non-nulls. Warnings are only logged: null shares, imputed hours, out-of-range values.
- Results are shown on the dashboard's *Datakvalitet* page.
 
## Conventions
 
- `snake_case`. Units go in column names (`temp_c`, `nok_per_kwh`) and booleans are prefixed `is_`/`has_`.
- Session time zone is UTC. `hour_utc` is the key; local columns are derived using `Europe/Oslo`.
- Every `ops` row carries `run_id`, so a job run can be traced across tasks.
- Secrets are only read via `dbutils.secrets`, never printed.
- Code and tables are in English, the dashboard in Norwegian.
 
## Limitations
 
One station represents all of NO2. Prices exclude VAT and fees. NO2 prices are driven mainly by reservoir levels, exports and gas prices, so expect a weak, seasonal temperature effect.
 