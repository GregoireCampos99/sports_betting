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
