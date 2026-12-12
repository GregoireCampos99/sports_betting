# Bundesliga pre-match benchmark

Run from the project root in a Python environment with the dependencies
in pyproject.toml. Data source [Football-Data Germany](https://www.football-data.co.uk/germanym.php).
These commands use a fresh directory and do not touch the warehouse.

```bash
set -e
data=$(mktemp -d)
for season in 1819 1920 2021 2122 2223 2324 2425 2526; do
  curl -fsSL "https://www.football-data.co.uk/mmz4281/$season/D1.csv" -o "$data/$season.csv"
done
(cd "$data" && sha256sum -c -) < docs/bundesliga.sha256
python -m pytest -q
python -m src.benchmark "$data" --output "$data/predictions.csv"
```

The loader requires 306 unique home/away pairs per season, completed scores
and decimal Bet365 prices. The output contains one row per fixture and model.
Result codes 0, 1 and 2 mean home, draw and away. The market row uses
normalized reciprocal B365H/D/A prices. No prices enter the four models.

## Protocol

Use 2018/19–2019/20 as history. Select M3's half-life by minimum log loss
on 2020/21–2022/23 among 60, 120, 180 and 365 days. Freeze the winning
365 days for 2023/24–2025/26. Refit on expanding history each match date,
excluding the current and previous calendar day. Earlier test results enter
later forecasts once eligible. This approximates a day-ahead decision.
The source lacks exact odds capture times and historical data vintages.

- M0 uses league outcome frequencies with one pseudo-count per outcome.
- M1 uses Elo with K=20, 60 points home advantage and a Davidson draw term.
- M2 uses independent Poisson goals with league home and away scoring rates.
  Adapted from Predictive-Model-WC calibrate.py at f1df475, the iterative
  fit adjusts scoring and conceding for opponent strength and shrinks each
  toward league average with eight prior matches. Unseen clubs start average.
- M3 adds exponential decay and estimates Dixon-Coles rho on training scores.
  The normalized Poisson grid is summed directly over home wins, draws and
  away wins. No tournament simulation or confederation priors are needed.

## Held-out results for 918 matches

| Model | Natural log loss | Brier (sum over three classes) | Accuracy |
| --- | ---: | ---: | ---: |
| M0 | 1.078881 | 0.653532 | 42.05% |
| M1 | 0.995089 | 0.593257 | 51.20% |
| M2 | 1.001188 | 0.596871 | 50.00% |
| M3 | 0.992379 | 0.591335 | 51.53% |
| Bet365 | 0.961999 | 0.570702 | 53.59% |

Lower loss is better. Across 5,000 paired calendar-week bootstrap resamples,
the approximate 95% interval for M3 minus Elo log loss was [-0.01155, 0.00609].
Elo had lower loss in the final two seasons. M3 minus the market was
[0.02146, 0.03935]. Weeks may still be correlated. These comparisons do
not establish profitability. Next collect timestamped prices, verify club
identity mappings and evaluate calibration on a new period before tuning.
The ingestion league-key fix applies only to future imports. Audit stored
rows against sport_key before using historical warehouse quotes.

## Market research

After downloading the same CSVs, choose a new output directory and run

```sh
python -m src.markets "$data" reports
```

This is an offline simulation. The M3 half-life stays at 365 days. The 2020/21
through 2022/23 validation games fit one convex M3 weight per market by
minimum log loss, with the remainder on normalized Bet365 probabilities.
The 2023/24 through 2025/26 evaluation games have already been inspected
during development. Reserve later seasons for independent confirmation.

- forecasts.csv contains validation and test rows, with one row per outcome.
  M3 uses the same daily score grid for 1X2, totals and both teams to score.
  Over means at least three goals. BTTS means each side scored at least once.
  Missing or invalid prices exclude the entire market for that fixture from
  price-based analyses. Optional BTTS_Y and BTTS_N columns accept decimal
  prices from a verified source. Neither exists in the downloaded data.
- scores.csv gives outcome log loss and summed multiclass Brier per match.
  Compare models on matched coverage. calibration.csv
  groups probabilities by selection in ten-point bins, left-inclusive with
  1 included in the last bin. The 95% Wilson intervals are descriptive and
  assume independent matches. Small bins can be noisy.
- returns.csv gives season and aggregate results at strict expected-return
  cutoffs of 0%, 5% and 10%. Each experiment is separate. Within a fixture
  and market pick only the highest p * decimal_price - 1 above the cutoff.
  Risk one unit, settle wins at price minus one and losses at minus one.
  ROI is profit divided by units risked. Drawdown is the largest decline from
  a prior peak in cumulative daily profit starting at zero. No fees, slippage,
  limits or compounding. Intervals resample active calendar weeks 5,000 times
  using seed 42. Rare outcomes, few weeks, multiple comparisons and serial
  dependence limit inference. No ROI is reported for zero selections.
- ledger.csv records the positive-EV selections. selected_calibration.csv
  compares estimated and observed rates by odds band for these selections.
  Do not sum rows across models or markets as a single strategy.

### Results using the recorded input hashes

| Market | M3 log loss | Market log loss | M3 blend weight | Blend log loss |
| --- | ---: | ---: | ---: | ---: |
| 1X2 | 0.992379 | 0.961999 | 13.56% | 0.964823 |
| Over/under 2.5 | 0.649635 | 0.643081 | 0% | 0.643081 |
| BTTS | 0.668014 | unavailable | unavailable | unavailable |

M3's positive-EV rule lost 220.88 units over 749 match-result selections
and 62.39 over 555 totals selections. Both lost in each test season.
On 34 selected 1X2 prices above 10, mean M3 probability was 11.52% and
one outcome won. The match-result blend lost 75.77 units on 121 selections.
The totals blend made no selections. None of these results demonstrates
a profitable strategy. Bet365 price timestamps are unverified. Future
The Odds API imports record captured_at in UTC separately from last_update.

### Optional squad experiment

```sh
python -m src.markets "$data" reports-with-squads --warehouse warehouse.duckdb --teams teams.csv
```

Provide a one-to-one CSV with columns team_id,name mapping API-Football IDs
to exact Football-Data names. The warehouse is opened read-only. League 78
fixtures join by UTC match date and both mapped teams. Supply UTC timestamps.
The feature query uses finished games over the preceding 120 days with kickoff
at least 27 hours earlier, ratings available by kickoff minus 24 hours and at
least 11 rated players per side. A team's strength is its minutes-weighted
rating. Absence burden is the share of those minutes played by players last
reported missing, injured or out for the target fixture by that cutoff.
Questionable players are not counted as absent. At least one recognized
report per side is required. This is a coverage proxy, not a complete roster.
Transfers, selective injury reporting and late backfills can bias the sample.
New API imports read injury type/reason from player fields with legacy fallback.

Home minus away strength and away minus home absence shift the log probabilities
of home and away wins in opposite directions, followed by normalization.
Fit bounded, regularized coefficients and scales on at least 100 eligible
validation fixtures. Compare Squad with MatchedM3 on the same test fixtures.
Missing coverage stops the optional analysis. This path has synthetic tests
only. No real player warehouse was available for the reported results.
