# Bundesliga seasonality experiment

Keep M3 as the default. Run the data download in bundesliga.md, then use a
new output folder. The optional ninth CSV is Football-Data D1 for 2026/27.

```sh
curl -fsSL https://www.football-data.co.uk/mmz4281/2627/D1.csv -o "$data/2627.csv"
python -m src.seasonality "$data" season-report --fresh "$data/2627.csv"
```

The ninth file was frozen through 6 December 2026 (108 fixtures, original
SHA256 35add8e782fc8a571e8b56c1afb6cba5690701856a08db83db2b70799947f285).
The feed can change. Omit --fresh to run just the original eight seasons.

## Design

Start with M3's previously chosen 365-day half-life, eight pseudo-games and
two-calendar-day lag. Refit on every eligible match date. Assume the season's
participating clubs are known at kickoff. Prices never enter the fits.

- M4 multiplies historical weights by 0.6 per season boundary.
- M5 changes the eight-game prior for clubs absent the preceding season.
  Estimate scoring and conceding relative to home/away means using only
  completed earlier seasons, shrinking toward neutral by 34 team games.
  Exclude 2018/19 from promotion labels because 2017/18 is unavailable.
- M6 combines M4 and M5.
- M7 adds separate home and away goal multipliers to M6 based on earlier
  seasons' phase averages relative to overall rates, with 306 matches of
  shrinkage toward 1. Phases use nine chronological fixtures per round
  as a proxy, so rescheduled games can differ from official matchdays.
- No player turnover variant was fitted. The required warehouse is absent.

Choose one candidate by pooled 2020/21–2022/23 log loss, including M3.
M5 edged M3 by 0.000073. Compare historical results on 2023/24–2025/26
as exploratory because these seasons informed the hypotheses. Evaluate only
the frozen choice, M3 and the normalized Bet365 benchmark on 2026/27.
The paired intervals use 5,000 week-level bootstrap samples. These describe
the observed period, exclude model-selection uncertainty and are especially
fragile with only 12 rounds. Do not tune against the new sample.

## Findings

M5 improved historical log loss by 0.00294, but worsened the new period by
0.00120. Both intervals span zero. M7's lower historical loss did not justify
switching the chosen model. M5 reduced estimated promoted-team win rates
from 27.9% to 23.6% against 21.1% realized over 204 historical team appearances.
Historical M3 ROI was -41.5% in rounds 1–5 and -36.7% in the first 14 days
after a January restart following a gap of 14+ days, versus -29.5% overall.
The market log-loss advantage was 0.047 and 0.035 in those windows versus
0.030 overall. Return assumptions and limitations are in bundesliga.md.

Across 2,448 games, the exploratory phase comparison of goals (0 to 4, 5+)
gave chi-square p=0.303. Returning clubs' mean goal differences in successive
17-match blocks correlated 0.73 within seasons and 0.60 across boundaries
(111 club-season pairs). Neither diagnostic establishes a causal effect.
Keep tracking M5 unchanged and compare on subsequent, untouched fixtures.
