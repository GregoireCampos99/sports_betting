# Collecting and checking football data

Use this path for player research or prospective quote capture. The
[offline benchmark](bundesliga.md) works independently. Live collection uses
provider quotas and writes to DuckDB. Back up any existing database first.

## Before a live run

1. Install the dependencies in the [project setup](../ReadMe.md#setup).
   Set `API_FOOTBALL_KEY` and `THE_ODDS_API_KEY` in the process environment
   before starting Python. The latter also accepts `ODDS_API_KEY`. Keep
   credentials out of logs, notebooks and Git.
2. Check `DB_PATH` in [the API-Football pipeline](../src/ingest/explore_data_pipeline.py).
   It contains a machine-specific Windows path. Set it locally to a writable
   file. The [odds loader](../src/ingest/loaders.py) constructs `DB()`, which
   defaults to `warehouse.duckdb` in the working directory. Point both at the
   same file if you intend to join the data. Inspect local changes before committing.
3. Review [run_ingest.py](../run_ingest.py). Its current fixture loop targets
   2020, 2021 and 2022 for England, France, Germany, Italy and Spain. Bundesliga
   is league ID 78. Limit both the fixture loop and separate odds loop for a
   small trial. The fixture pipeline makes per-match player requests and
   currently calls fixture ingestion twice per league and season.
4. Once the paths, scope and quota are appropriate, run `python run_ingest.py`
   from the repository root. Match results come from API-Football. The Odds
   API request fetches current three-way prices. Changing the fixture seasons
   does not backfill historical prices or schedule future captures.

## Inspect the database

Run this Python example from the directory containing the configured database.
Opening it read-only prevents accidental creation of an empty database.

```python
import duckdb

with duckdb.connect("warehouse.duckdb", read_only=True) as con:
    print(con.execute("SHOW TABLES").fetchall())
    print(con.execute("""
        SELECT season, count(*) AS fixtures, count(home_goals) AS scored
        FROM fact_fixtures WHERE league_id = 78
        GROUP BY season ORDER BY season
    """).fetchall())
```

Check `DESCRIBE odds` before using the queries below. The live snapshot table
has one row per event, bookmaker and market with three price columns. The
[reference schema](schema.md) describes a different selection-level layout.
Older imports may lack `captured_at` or carry a Bundesliga label for other
leagues. Treat missing capture times as unknown.

```sql
SELECT sport_key, league_key, count(*) AS snapshots
FROM odds
GROUP BY sport_key, league_key;

SELECT event_id, bookmaker, market, captured_at, commence_time,
       price_home, price_draw, price_away
FROM odds
WHERE sport_key = 'soccer_germany_bundesliga'
  AND market = 'h2h'
  AND captured_at <= commence_time - INTERVAL '24 hours'
  AND price_home > 1 AND price_draw > 1 AND price_away > 1
QUALIFY row_number() OVER (
    PARTITION BY event_id, bookmaker, market ORDER BY captured_at DESC
) = 1;
```

The second query selects the last complete quote observed by the cutoff.
Check for conflicting duplicate timestamps and rescheduled kickoffs before
joining fixtures. Keep provider `last_update` separate from local `captured_at`.
Match teams using verified identifiers and inspect unmatched fixtures.

## Player coverage

The [squad experiment](bundesliga.md#optional-squad-experiment) needs
`fact_fixtures`, `fact_player_stats_match` and `fact_injuries`. Check the
range of `updated_ts` values before training. A retrospective import today
may have thousands of rows but no reports known before historical kickoffs.
Preserve the original timestamps. If coverage is insufficient, continue with
the results-only benchmark and collect dated snapshots for future evaluation.
